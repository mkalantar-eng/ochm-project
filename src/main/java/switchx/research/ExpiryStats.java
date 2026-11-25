package switchx.research;

/**
 * A snapshot of a map's expiry counters (design §5.6).
 *
 * @param expiredCount          entries physically removed because they expired,
 *                              by a write that found them or by a drain
 * @param drainRuns             completed or interrupted maintenance drains
 * @param drainBudgetExhausted  drains that stopped on their node or time budget
 *                              with due work left (if this keeps rising, call
 *                              {@code expireNow()} more often or raise the budget)
 */
public record ExpiryStats(long expiredCount, long drainRuns, long drainBudgetExhausted) {
}
