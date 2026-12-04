package service

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	// openAICodexCreditsSnapshotStaleAfter 是本地积分快照参与 429 判定与调度放行
	// 时允许的最大年龄。积分只在套餐窗口耗尽期被消耗、变化缓慢，但过旧的快照
	// 不足以证明"现在仍有积分"；过期后一律回退到原有行为（按窗口耗尽冻结账号、
	// 按阈值暂停调度），避免拿陈旧余额持续豁免上游限制。
	openAICodexCreditsSnapshotStaleAfter = 8 * time.Hour

	codexCreditsHasCreditsHeader = "x-codex-credits-has-credits"
	codexCreditsUnlimitedHeader  = "x-codex-credits-unlimited"
	codexCreditsBalanceHeader    = "x-codex-credits-balance"
)

// openAICodexCreditsAvailable 报告账号是否仍有可消耗的 Codex 积分（点数）。
//
// 与重置卡（reset credit）是两套独立额度：窗口 100% 后上游仍允许继续消耗积分
// 提供服务，此时 429 只代表本次请求被瞬时限流，不代表账号在窗口级别不可用。
// 若不区分，网关会把这类 429 按"窗口耗尽"冻结到窗口重置（数天），积分可用期
// 内账号完全不可调度，与上游实际能力矛盾。
//
// 判据优先级：
//  1. 429 响应头的 x-codex-credits-has-credits/-unlimited/-balance（现场信息，
//     但上游是否在 429 上携带这些头未证实，故不能只依赖它）；
//  2. 账号本地 codex_credits_snapshot（/wham/usage 或上一次 429 落库的快照），
//     要求仍在有效期内。
func openAICodexCreditsAvailable(account *Account, headers http.Header, now time.Time) bool {
	if account == nil || account.Platform != PlatformOpenAI {
		return false
	}
	if credits, ok := codexCreditsFromHeaders(headers); ok {
		return openAICreditsUsable(credits)
	}
	return openAICodexCreditsSnapshotUsable(openAICodexCreditsSnapshotFromExtra(account.Extra), now)
}

// codexCreditsFromHeaders 解析响应头里的积分状态。第二个返回值为 false 表示响应
// 完全没带积分信息，调用方应回退到本地快照。
func codexCreditsFromHeaders(headers http.Header) (*OpenAICredits, bool) {
	if headers == nil {
		return nil, false
	}
	rawHasCredits := strings.TrimSpace(headers.Get(codexCreditsHasCreditsHeader))
	if rawHasCredits == "" {
		return nil, false
	}
	credits := &OpenAICredits{
		HasCredits: strings.EqualFold(rawHasCredits, "true"),
		Unlimited:  strings.EqualFold(strings.TrimSpace(headers.Get(codexCreditsUnlimitedHeader)), "true"),
	}
	if balance := strings.TrimSpace(headers.Get(codexCreditsBalanceHeader)); balance != "" {
		value := balance
		credits.Balance = &value
	}
	return credits, true
}

// openAICreditsUsable 判定一份积分状态是否"确实可以继续用"。
func openAICreditsUsable(credits *OpenAICredits) bool {
	if credits == nil || !credits.HasCredits {
		return false
	}
	if credits.Unlimited {
		return true
	}
	// has_credits=true 但没给余额时按可用处理：上游对无限额场景不下发 balance。
	if credits.Balance == nil {
		return true
	}
	return openAICreditsBalancePositive(credits.Balance)
}

// openAICodexCreditsSnapshotFromExtra 从账号 extra 里解析积分快照。
func openAICodexCreditsSnapshotFromExtra(extra map[string]any) *openAICreditsSnapshot {
	if len(extra) == 0 {
		return nil
	}
	raw, ok := extra[openaiQuotaCreditsKey]
	if !ok || raw == nil {
		return nil
	}
	encoded, err := json.Marshal(raw)
	if err != nil {
		return nil
	}
	var snapshot openAICreditsSnapshot
	if err := json.Unmarshal(encoded, &snapshot); err != nil {
		return nil
	}
	return &snapshot
}

// openAICodexCreditsSnapshotUsable 判定本地积分快照是否新鲜且仍有余额。
func openAICodexCreditsSnapshotUsable(snapshot *openAICreditsSnapshot, now time.Time) bool {
	if snapshot == nil || snapshot.Credits == nil || snapshot.FetchedAt <= 0 {
		return false
	}
	age := now.Sub(time.Unix(snapshot.FetchedAt, 0))
	if age < 0 || age >= openAICodexCreditsSnapshotStaleAfter {
		return false
	}
	return openAICreditsUsable(snapshot.Credits)
}

// openAICreditsBalancePositive 解析上游的十进制字符串余额（可能为空或 "0"）。
func openAICreditsBalancePositive(balance *string) bool {
	if balance == nil {
		return false
	}
	trimmed := strings.TrimSpace(*balance)
	if trimmed == "" {
		return false
	}
	value, err := strconv.ParseFloat(trimmed, 64)
	return err == nil && value > 0
}

// persistCodexCreditsSnapshotFromHeaders 用 429 响应头里的积分信息刷新本地积分
// 快照。上游只在响应头里给出读数时，账号行的快照可能已经过期（管理端查询不是
// 每次都会落库），过期快照会让后续请求重新按窗口耗尽冻结账号，所以这里顺手把
// 观测到的积分状态写回，供下一次 429 判定与调度放行使用。
//
// 响应头没带积分信息时不做任何写入：不能用缺失信息推断余额。
func (s *RateLimitService) persistCodexCreditsSnapshotFromHeaders(ctx context.Context, account *Account, headers http.Header) {
	if s == nil || s.accountRepo == nil || account == nil || account.ID <= 0 {
		return
	}
	credits, ok := codexCreditsFromHeaders(headers)
	if !ok {
		return
	}
	update := map[string]any{
		openaiQuotaCreditsKey: openAICreditsSnapshot{Credits: credits, FetchedAt: time.Now().Unix()},
	}
	if err := s.accountRepo.UpdateExtra(ctx, account.ID, update); err != nil {
		slog.Warn("openai_429_credits_snapshot_persist_failed", "account_id", account.ID, "error", err)
	}
}
