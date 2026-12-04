//go:build unit

package service

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// codex429Headers 还原线上事故（上游 issue #7882）的 429 响应头：
// 7d 窗口 100%（靠积分续命）、5h 窗口 93%。
// 修复前该响应会把账号冻结到周窗口重置（312384s≈3.6 天），期间账号被调度器
// 完全排除（pool=0），尽管上游实测仍可凭积分正常服务。
func codex429Headers() http.Header {
	headers := http.Header{}
	headers.Set("x-codex-primary-used-percent", "93") // 5h
	headers.Set("x-codex-primary-window-minutes", "300")
	headers.Set("x-codex-primary-reset-after-seconds", "10085")
	headers.Set("x-codex-secondary-used-percent", "100") // 7d
	headers.Set("x-codex-secondary-window-minutes", "10080")
	headers.Set("x-codex-secondary-reset-after-seconds", "312384")
	headers.Set("x-codex-plan-type", "plus")
	return headers
}

func codex429HeadersWithCredits() http.Header {
	headers := codex429Headers()
	headers.Set(codexCreditsHasCreditsHeader, "True")
	headers.Set(codexCreditsBalanceHeader, "2997.3994180000")
	headers.Set(codexCreditsUnlimitedHeader, "False")
	return headers
}

func codexCreditsSnapshotExtra(fetchedAt time.Time, hasCredits bool, unlimited bool, balance string) map[string]any {
	return map[string]any{
		openaiQuotaCreditsKey: map[string]any{
			"credits": map[string]any{
				"has_credits": hasCredits,
				"unlimited":   unlimited,
				"balance":     balance,
			},
			"fetched_at": fetchedAt.Unix(),
		},
	}
}

func TestOpenAICodexCreditsAvailable_ResponseHeaders(t *testing.T) {
	now := time.Now()
	account := &Account{ID: 1, Platform: PlatformOpenAI, Type: AccountTypeOAuth}

	cases := []struct {
		name   string
		mutate func(http.Header)
		want   bool
	}{
		{"有点数且余额为正", func(http.Header) {}, true},
		{"has-credits=false", func(h http.Header) {
			h.Set(codexCreditsHasCreditsHeader, "False")
		}, false},
		{"has-credits=true 但余额为 0", func(h http.Header) {
			h.Set(codexCreditsBalanceHeader, "0")
		}, false},
		{"has-credits=true 且无限额", func(h http.Header) {
			h.Set(codexCreditsUnlimitedHeader, "True")
			h.Del(codexCreditsBalanceHeader)
		}, true},
		{"响应头完全没有积分信息时回退快照", func(h http.Header) {
			h.Del(codexCreditsHasCreditsHeader)
			h.Del(codexCreditsBalanceHeader)
			h.Del(codexCreditsUnlimitedHeader)
		}, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			headers := codex429HeadersWithCredits()
			tc.mutate(headers)
			require.Equal(t, tc.want, openAICodexCreditsAvailable(account, headers, now))
		})
	}
}

func TestOpenAICodexCreditsAvailable_SnapshotFallback(t *testing.T) {
	now := time.Now()
	headers := codex429Headers() // 无积分响应头，强制走本地快照

	t.Run("新鲜快照且有点数", func(t *testing.T) {
		account := &Account{ID: 2, Platform: PlatformOpenAI, Extra: codexCreditsSnapshotExtra(now.Add(-time.Hour), true, false, "2997.3994180000")}
		require.True(t, openAICodexCreditsAvailable(account, headers, now))
	})

	t.Run("过期快照不豁免", func(t *testing.T) {
		account := &Account{ID: 3, Platform: PlatformOpenAI, Extra: codexCreditsSnapshotExtra(now.Add(-openAICodexCreditsSnapshotStaleAfter-time.Minute), true, false, "100")}
		require.False(t, openAICodexCreditsAvailable(account, headers, now))
	})

	t.Run("快照里没有点数", func(t *testing.T) {
		account := &Account{ID: 4, Platform: PlatformOpenAI, Extra: codexCreditsSnapshotExtra(now, false, false, "0")}
		require.False(t, openAICodexCreditsAvailable(account, headers, now))
	})

	t.Run("快照无限额", func(t *testing.T) {
		account := &Account{ID: 5, Platform: PlatformOpenAI, Extra: codexCreditsSnapshotExtra(now, true, true, "0")}
		require.True(t, openAICodexCreditsAvailable(account, headers, now))
	})

	t.Run("账号没有快照", func(t *testing.T) {
		account := &Account{ID: 6, Platform: PlatformOpenAI}
		require.False(t, openAICodexCreditsAvailable(account, headers, now))
	})
}

// openAI429CreditsRepo 记录 SetRateLimited 的解冻时刻，用于区分"窗口级冻结（数天）"
// 与"秒级短冷却"；UpdateExtra 按真实仓储的语义做 key 级合并。
type openAI429CreditsRepo struct {
	openAI429SnapshotRepo
	rateLimitedUntil time.Time
	extraUpdates     map[string]any
}

func (r *openAI429CreditsRepo) SetRateLimited(_ context.Context, id int64, until time.Time) error {
	r.rateLimitedID = id
	r.rateLimitedUntil = until
	return nil
}

func (r *openAI429CreditsRepo) UpdateExtra(_ context.Context, _ int64, updates map[string]any) error {
	if r.extraUpdates == nil {
		r.extraUpdates = make(map[string]any, len(updates))
	}
	for key, value := range updates {
		r.extraUpdates[key] = value
	}
	r.updatedExtra = r.extraUpdates
	return nil
}

// 七日内重置时刻（秒），与 codex429Headers 的 secondary-reset-after-seconds 对齐。
const codex429WeeklyResetSeconds = 312384

// TestHandle429_OpenAIWithCreditsDefersToShortCooldown 回归测试：
// 7d=100% 但积分可用时，429 不得冻结到周窗口重置（修复前为 +3.6 天）。
func TestHandle429_OpenAIWithCreditsDefersToShortCooldown(t *testing.T) {
	repo := &openAI429CreditsRepo{}
	svc := NewRateLimitService(repo, nil, nil, nil, nil)
	account := &Account{ID: 126, Platform: PlatformOpenAI, Type: AccountTypeOAuth}

	svc.handle429(context.Background(), account, codex429HeadersWithCredits(), nil)

	require.Equal(t, account.ID, repo.rateLimitedID, "仍写入短冷却，避免瞬时反复撞击上游")
	require.NotZero(t, repo.rateLimitedUntil)
	require.Positive(t, time.Until(repo.rateLimitedUntil))
	require.Less(t, time.Until(repo.rateLimitedUntil), time.Hour, "应为秒级短冷却，而不是窗口级冻结")
	require.Equal(t, 100.0, repo.extraUpdates["codex_7d_used_percent"], "codex 用量快照仍应被持久化")
	// 响应头里的积分读数要落回快照，否则下一次 429 只能读到旧余额。
	snapshot, ok := repo.extraUpdates[openaiQuotaCreditsKey].(openAICreditsSnapshot)
	require.True(t, ok, "应写入积分快照")
	require.NotNil(t, snapshot.Credits)
	require.True(t, snapshot.Credits.HasCredits)
	require.True(t, openAICodexCreditsSnapshotUsable(&snapshot, time.Now()))
}

// TestHandle429_OpenAICreditsViaSnapshotDefersToShortCooldown 与上同，
// 但积分信息只存在于本地快照（429 响应未携带积分头）。
func TestHandle429_OpenAICreditsViaSnapshotDefersToShortCooldown(t *testing.T) {
	repo := &openAI429CreditsRepo{}
	svc := NewRateLimitService(repo, nil, nil, nil, nil)
	account := &Account{
		ID:       127,
		Platform: PlatformOpenAI,
		Type:     AccountTypeOAuth,
		Extra:    codexCreditsSnapshotExtra(time.Now(), true, false, "2997.3994180000"),
	}

	svc.handle429(context.Background(), account, codex429Headers(), nil)

	require.Equal(t, account.ID, repo.rateLimitedID)
	require.Less(t, time.Until(repo.rateLimitedUntil), time.Hour)
}

// TestHandle429_OpenAIWithoutCreditsStillFreezesUntilWindowReset 无积分时保持原行为：
// 窗口耗尽仍冻结到周窗口重置（确认修复未放宽既有语义）。
func TestHandle429_OpenAIWithoutCreditsStillFreezesUntilWindowReset(t *testing.T) {
	repo := &openAI429CreditsRepo{}
	svc := NewRateLimitService(repo, nil, nil, nil, nil)
	account := &Account{ID: 128, Platform: PlatformOpenAI, Type: AccountTypeOAuth}

	svc.handle429(context.Background(), account, codex429Headers(), nil)

	require.Equal(t, account.ID, repo.rateLimitedID)
	require.Greater(t, time.Until(repo.rateLimitedUntil), 72*time.Hour, "无积分时应保持原行为：冻结到周窗口重置")
	require.InDelta(t, float64(codex429WeeklyResetSeconds), time.Until(repo.rateLimitedUntil).Seconds(), 5)
}
