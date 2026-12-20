package clickhouse

import (
	"strconv"
	"strings"
	"time"

	"github.com/observa-platform/observa/services/observa-query-service/internal/domain"
)

// Query design notes (observa.normalized_events):
//
//   - ENGINE ReplacingMergeTree(version), ORDER BY (tenant_id, dedup_key),
//     PARTITION BY cityHash64(tenant_id) % 16, bloom filters on user_id and
//     session_id. Every statement filters on tenant_id first, which selects
//     one partition and a primary-key range; actor and session lookups add
//     the bloom-filtered column.
//   - event_time is not in the sorting key, so time predicates reduce the
//     rows aggregated and returned but do not prune granules. Because the
//     sorting key is a hash, one actor's or session's rows are scattered
//     over the tenant's granules; the bloom filters prune well only for
//     rare identifiers.
//   - Listings therefore work in two phases inside one statement: a narrow
//     ranking subquery selects the page's keys with cheap aggregates
//     (min/max/countIf), and only those keys are fully aggregated or
//     materialized. On a 5M-row tenant this cut the 31-day session listing
//     from ~780 MiB to ~100 MiB peak memory and the heavy-actor activity
//     page from 5.2 GiB to 0.8 GiB read (see the service README).
//   - Duplicates of a logical event (same dedup_key) remain visible until
//     background merges. Listings keep one row per dedup_key with
//     LIMIT 1 BY; aggregates count uniqExact(dedup_key). FINAL is not used.
//   - Absent optional context fields are stored as ''. They are excluded
//     from identity grouping and mapped to null in responses.
//   - "Latest" values use argMax over (event_time, dedup_key), the same
//     total order as the activity timeline, so ties on event_time resolve
//     deterministically and agree with the most recent activity.
//   - Bounded value lists use groupArraySortedDistinct(N): the N
//     lexicographically smallest distinct values. groupUniqArray(N) keeps
//     an arbitrary N, which changed between identical requests.
//   - Fragments below are constant SQL. Request values are only ever bound
//     through builder.bind as typed parameters.

const dateTimeType = "DateTime64(9, 'UTC')"

// builder accumulates constant SQL predicates and their bound parameters.
type builder struct {
	where  []string
	having []string
	params map[string]string
}

func newBuilder(tenant domain.TenantID) *builder {
	b := &builder{params: map[string]string{}}
	b.where = append(b.where, "tenant_id = "+b.bind("tenant_id", "String", string(tenant)))
	return b
}

// bind registers a parameter and returns its placeholder.
func (b *builder) bind(name, typ, value string) string {
	b.params[name] = value
	return "{" + name + ":" + typ + "}"
}

func (b *builder) bindTime(name string, t time.Time) string {
	return b.bind(name, dateTimeType, formatTime(t))
}

func (b *builder) whereSQL() string {
	return "\nWHERE " + strings.Join(b.where, "\n  AND ")
}

func (b *builder) havingSQL() string {
	if len(b.having) == 0 {
		return ""
	}
	return "\nHAVING " + strings.Join(b.having, "\n  AND ")
}

func (b *builder) limitSQL(limit int) string {
	return "\nLIMIT " + b.bind("row_limit", "UInt32", strconv.Itoa(limit))
}

// window adds [from, to) bounds on event_time. A nil bound is open.
func (b *builder) window(from, to *time.Time) {
	b.where = append(b.where, b.windowPredicates(from, to)...)
}

// windowPredicates binds [from, to) bounds and returns their predicates
// without adding them to the WHERE clause.
func (b *builder) windowPredicates(from, to *time.Time) []string {
	var preds []string
	if from != nil {
		preds = append(preds, "event_time >= "+b.bindTime("window_from", *from))
	}
	if to != nil {
		preds = append(preds, "event_time < "+b.bindTime("window_to", *to))
	}
	return preds
}

// aggregator renders aggregate calls restricted to the rows that satisfy
// cond (constant SQL with bound placeholders; "" means every row read).
type aggregator struct{ cond string }

// of renders fn(args), or fnIf(args, pred AND cond) when a predicate
// applies. params are the parameters of a parametric aggregate, such as
// the size limit of groupArraySortedDistinct.
func (a aggregator) of(fn, params, args, pred string) string {
	cond := pred
	switch {
	case a.cond == "":
	case cond == "":
		cond = a.cond
	default:
		cond = pred + " AND " + a.cond
	}
	name := fn
	if cond != "" {
		name += "If"
		args += ", " + cond
	}
	if params != "" {
		name += "(" + params + ")"
	}
	return name + "(" + args + ")"
}

// keyset returns "(timeExpr, keyExpr) > / < (position)" for the order.
func (b *builder) keyset(timeExpr, keyExpr string, keyType string, order domain.SortOrder, after domain.Position) string {
	op := " > "
	if order == domain.Descending {
		op = " < "
	}
	return "(" + timeExpr + ", " + keyExpr + ")" + op + "(" +
		b.bindTime("after_time", after.Time) + ", " + b.bind("after_key", keyType, after.Key) + ")"
}

func direction(order domain.SortOrder) string {
	if order == domain.Descending {
		return "DESC"
	}
	return "ASC"
}

var listedValues = strconv.Itoa(domain.MaxListedValues)

// latestOrder is the argMax ordering key for "latest" values. dedup_key
// breaks ties between events with the same event_time.
const latestOrder = "(event_time, dedup_key)"

// boundedList is the aggregate for a bounded, sorted list of distinct
// values (see MaxListedValues). Its result is already sorted.
const boundedList = "groupArraySortedDistinct"

// breakdownColumns aggregate the bounded activity summary. Category
// literals are the contract's closed CloudEvents type enum.
const breakdownColumns = `
    uniqExact(dedup_key) AS activity_count,
    uniqExactIf(dedup_key, outcome = 'succeeded') AS outcome_succeeded,
    uniqExactIf(dedup_key, outcome = 'failed') AS outcome_failed,
    uniqExactIf(dedup_key, outcome = 'denied') AS outcome_denied,
    uniqExactIf(dedup_key, outcome = 'cancelled') AS outcome_cancelled,
    uniqExactIf(dedup_key, outcome = 'unknown') AS outcome_unknown,
    uniqExactIf(dedup_key, outcome = '') AS outcome_unspecified,
    uniqExactIf(dedup_key, event_type = 'com.observa.user_action') AS category_user_action,
    uniqExactIf(dedup_key, event_type = 'com.observa.business_state') AS category_business_state,
    uniqExactIf(dedup_key, event_type = 'com.observa.technical_signal') AS category_technical_signal,
    uniqExact(event_name) AS distinct_event_names`

type breakdownRow struct {
	ActivityCount           uint64 `json:"activity_count"`
	OutcomeSucceeded        uint64 `json:"outcome_succeeded"`
	OutcomeFailed           uint64 `json:"outcome_failed"`
	OutcomeDenied           uint64 `json:"outcome_denied"`
	OutcomeCancelled        uint64 `json:"outcome_cancelled"`
	OutcomeUnknown          uint64 `json:"outcome_unknown"`
	OutcomeUnspecified      uint64 `json:"outcome_unspecified"`
	CategoryUserAction      uint64 `json:"category_user_action"`
	CategoryBusinessState   uint64 `json:"category_business_state"`
	CategoryTechnicalSignal uint64 `json:"category_technical_signal"`
	DistinctEventNames      uint64 `json:"distinct_event_names"`
}

func (r breakdownRow) toDomain() domain.ActivityBreakdown {
	return domain.ActivityBreakdown{
		ActivityCount: r.ActivityCount,
		FailureCount:  r.OutcomeFailed,
		OutcomeCounts: domain.OutcomeCounts{
			Succeeded:   r.OutcomeSucceeded,
			Failed:      r.OutcomeFailed,
			Denied:      r.OutcomeDenied,
			Cancelled:   r.OutcomeCancelled,
			Unknown:     r.OutcomeUnknown,
			Unspecified: r.OutcomeUnspecified,
		},
		CategoryCounts: domain.CategoryCounts{
			UserAction:      r.CategoryUserAction,
			BusinessState:   r.CategoryBusinessState,
			TechnicalSignal: r.CategoryTechnicalSignal,
		},
		DistinctEvents: r.DistinctEventNames,
	}
}

// optional maps the storage convention for absent values (”) to nil.
func optional(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

// nonNil keeps JSON arrays as [] instead of null.
func nonNil(values []string) []string {
	if values == nil {
		return []string{}
	}
	return values
}
