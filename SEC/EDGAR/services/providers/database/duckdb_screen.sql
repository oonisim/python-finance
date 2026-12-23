-- Growth and operating quality are separate from externally attested evidence.
CREATE OR REPLACE VIEW report_metrics AS
SELECT *,
       CASE WHEN prior_revenue > 0 AND revenue >= 0
            THEN 100*(revenue/prior_revenue-1) END AS growth_pct,
       lag(period_end) OVER (PARTITION BY cik ORDER BY period_end,filed,accession) AS prev_end
FROM reports;

CREATE OR REPLACE VIEW report_rollup AS
SELECT cik, count(*) AS report_count,
       count(DISTINCT period_end) AS periods,
       count(growth_pct) AS comparable_growth,
       min(growth_pct) AS minimum_growth_pct,
       count(*) FILTER (WHERE prev_end IS NOT NULL
           AND date_diff('day',prev_end,period_end) BETWEEN 70 AND 110) AS adjacent_gaps,
       count(operating_income) AS op_count,
       count(prior_operating_income) AS prior_op_count,
       min(operating_income) AS min_operating_income,
       sum(operating_income) AS operating_income_four_quarters,
       sum(prior_operating_income) AS prior_operating_income_four_quarters,
       sum(revenue) AS revenue_four_quarters
FROM report_metrics GROUP BY cik;

CREATE OR REPLACE VIEW latest_report AS
SELECT * FROM report_metrics
QUALIFY row_number() OVER (PARTITION BY cik ORDER BY period_end DESC,filed,accession)=1;

CREATE OR REPLACE VIEW issuer_screen AS
SELECT i.*, r.report_count, r.periods, r.comparable_growth, r.minimum_growth_pct,
       r.revenue_four_quarters, r.operating_income_four_quarters,
       r.prior_operating_income_four_quarters, l.period_end AS latest_period,
       l.operating_income AS latest_operating_income,
       l.prior_operating_income AS latest_prior_operating_income,
       l.cfo_ytd AS latest_cfo_ytd, l.prior_cfo_ytd AS latest_prior_cfo_ytd,
       CASE
         WHEN r.report_count IS NULL THEN 'no_eligible_reports'
         WHEN r.report_count<>4 OR r.periods<>4 OR r.adjacent_gaps<>3 THEN 'incomplete_or_conflicting_reports'
         WHEN r.comparable_growth<>4 THEN 'missing_revenue_comparison'
         WHEN r.minimum_growth_pct<s.growth_floor THEN 'growth_fail'
         ELSE 'growth_pass' END AS growth_status,
       CASE
         WHEN r.op_count<>4 OR r.prior_op_count<>4 OR r.op_count IS NULL
           OR l.cfo_ytd IS NULL OR l.prior_cfo_ytd IS NULL THEN 'operating_evidence_incomplete'
         WHEN r.min_operating_income<=0 OR l.cfo_ytd<=0 THEN 'operating_profit_or_cash_fail'
         WHEN r.operating_income_four_quarters < r.prior_operating_income_four_quarters
           OR l.operating_income < l.prior_operating_income OR l.cfo_ytd < l.prior_cfo_ytd
           THEN 'operating_trend_review'
         ELSE 'operating_pass' END AS operating_status
FROM issuers i LEFT JOIN report_rollup r USING(cik)
LEFT JOIN latest_report l USING(cik) CROSS JOIN settings s;

CREATE OR REPLACE VIEW growth_candidates AS
SELECT * FROM issuer_screen WHERE growth_status='growth_pass' AND mechanical_status<>'excluded';

CREATE OR REPLACE VIEW operating_candidates AS
SELECT * FROM growth_candidates WHERE operating_status='operating_pass';

-- Explicitly typed evidence. Invalid, missing, or conflicting inputs do not pass.
CREATE OR REPLACE VIEW consensus_typed AS
SELECT try_cast(cik AS BIGINT) AS cik, upper(trim(ticker)) AS ticker, try_cast(period_end AS DATE) AS period_end,
       try_cast(announcement_at AS TIMESTAMPTZ) AS announcement_at,
       try_cast(estimate_at AS TIMESTAMPTZ) AS estimate_at,
       try_cast(eps_actual AS DOUBLE) AS eps_actual,
       try_cast(eps_estimate AS DOUBLE) AS eps_estimate,
       lower(trim(actual_basis)) AS actual_basis, lower(trim(estimate_basis)) AS estimate_basis,
       try_cast(revenue_actual AS DOUBLE) AS revenue_actual,
       try_cast(revenue_estimate AS DOUBLE) AS revenue_estimate,
       upper(trim(currency)) AS currency, trim(source_url) AS source_url,
       trim(actual_source_url) AS actual_source_url,
       announcement_at AS raw_announcement_at, estimate_at AS raw_estimate_at
FROM consensus_input;

CREATE OR REPLACE VIEW consensus_matches AS
SELECT r.cik, e.ticker, r.period_end, r.accession, r.filed, r.revenue, r.growth_pct,
       e.eps_actual, e.eps_estimate, e.actual_basis, e.estimate_basis,
       e.revenue_actual, e.revenue_estimate, e.announcement_at, e.estimate_at,
       e.source_url,e.actual_source_url,
       CASE WHEN e.announcement_at IS NOT NULL
          AND regexp_matches(e.raw_announcement_at,'(Z|[+-][0-9]{2}:[0-9]{2})$')
          AND year(e.announcement_at)=s.year AND CAST(e.announcement_at AS DATE)<=s.cutoff
          AND CAST(e.announcement_at AS DATE)>=r.period_end
          AND CAST(e.announcement_at AS DATE)<=r.filed
          AND regexp_matches(e.actual_source_url,'^https?://[^ ]+')
          THEN CAST(e.announcement_at AS DATE) END AS announcement_date,
       CASE WHEN e.cik IS NOT NULL
          AND e.announcement_at IS NOT NULL AND e.estimate_at IS NOT NULL
          -- Timestamp with explicit zone required; no inferred time for a date-only estimate.
          AND regexp_matches(e.raw_announcement_at,'(Z|[+-][0-9]{2}:[0-9]{2})$')
          AND regexp_matches(e.raw_estimate_at,'(Z|[+-][0-9]{2}:[0-9]{2})$')
          AND e.estimate_at<e.announcement_at
          AND year(e.announcement_at)=s.year
          AND CAST(e.announcement_at AS DATE)<=s.cutoff
          AND CAST(e.announcement_at AS DATE)>=r.period_end
          AND CAST(e.announcement_at AS DATE)<=r.filed
          AND isfinite(e.eps_actual) AND isfinite(e.eps_estimate)
          AND isfinite(e.revenue_actual) AND isfinite(e.revenue_estimate)
          AND e.revenue_actual>=0 AND e.revenue_estimate>=0
          AND e.actual_basis=e.estimate_basis
          AND e.actual_basis IN ('gaap_diluted','adjusted_diluted','gaap_basic','adjusted_basic')
          AND e.currency='USD'
          AND regexp_matches(e.source_url,'^https?://[^ ]+')
          AND regexp_matches(e.actual_source_url,'^https?://[^ ]+')
          -- Small explicit tolerance for provider rounding of USD actual revenue.
          AND abs(e.revenue_actual-r.revenue)<=greatest(10000.0,abs(r.revenue)*0.00001)
          THEN CASE WHEN e.eps_actual>=e.eps_estimate AND e.revenue_actual>=e.revenue_estimate
                    THEN 'pass' ELSE 'miss' END
          ELSE 'missing_invalid' END AS status
FROM report_metrics r LEFT JOIN consensus_typed e USING(cik,period_end) CROSS JOIN settings s;

CREATE OR REPLACE VIEW consensus_rollup AS
SELECT cik, ticker, count(*) AS matched_rows, count(DISTINCT period_end) AS matched_periods,
       count(*) FILTER (WHERE status='pass') AS passes
FROM consensus_matches GROUP BY cik,ticker;

CREATE OR REPLACE VIEW valuation_typed AS
SELECT try_cast(cik AS BIGINT) cik, upper(trim(ticker)) ticker, try_cast(price_date AS DATE) price_date,
       try_cast(price_usd AS DOUBLE) price_usd, try_cast(ttm_gaap_eps AS DOUBLE) ttm_gaap_eps,
       trim(source_url) source_url
FROM valuation_input;

-- Explicit issuer-wide review at time of screen (no inferred impact or normalized earnings).
CREATE OR REPLACE VIEW review_typed AS
SELECT try_cast(cik AS BIGINT) cik, try_cast(review_date AS DATE) review_date,
       lower(trim(industry_status)) industry_status, trim(industry_source_url) industry_source_url,
       lower(trim(social_status)) social_status, trim(social_source_url) social_source_url,
       lower(trim(core_earnings_status)) core_earnings_status,
       trim(core_earnings_source_url) core_earnings_source_url
FROM review_input;

CREATE OR REPLACE VIEW unique_valuations AS
SELECT v.* FROM valuation_typed v CROSS JOIN settings s
WHERE v.price_date<=s.as_of
QUALIFY count(*) OVER (PARTITION BY v.cik,v.ticker,v.price_date)=1
AND row_number() OVER (PARTITION BY v.cik,v.ticker ORDER BY v.price_date DESC)=1;

CREATE OR REPLACE VIEW unique_reviews AS
SELECT r.* FROM review_typed r CROSS JOIN settings s
WHERE r.review_date<=s.as_of
QUALIFY count(*) OVER (PARTITION BY r.cik,r.review_date)=1
AND row_number() OVER (PARTITION BY r.cik ORDER BY r.review_date DESC)=1;

CREATE OR REPLACE VIEW verified_screen AS
SELECT g.*, v.ticker, v.price_date,v.price_usd,v.ttm_gaap_eps,
       v.price_usd/nullif(v.ttm_gaap_eps,0) AS pe_ttm,
       v.source_url AS valuation_source_url,
       r.review_date,r.industry_source_url,r.social_source_url,r.core_earnings_source_url
FROM operating_candidates g JOIN consensus_rollup c USING(cik)
JOIN unique_valuations v ON v.cik=c.cik AND v.ticker=c.ticker JOIN unique_reviews r ON r.cik=g.cik
CROSS JOIN settings s
WHERE EXISTS (SELECT 1 FROM issuer_symbols sy WHERE sy.cik=g.cik AND upper(sy.ticker)=v.ticker)
  AND c.matched_rows=4 AND c.matched_periods=4 AND c.passes=4
  AND isfinite(v.price_usd) AND isfinite(v.ttm_gaap_eps)
  AND v.price_usd>0 AND v.price_usd<s.price_ceiling
  AND v.ttm_gaap_eps>0 AND v.price_usd/v.ttm_gaap_eps<s.pe_ceiling
  AND date_diff('day',v.price_date,s.as_of) BETWEEN 0 AND s.price_max_age_days
  AND regexp_matches(v.source_url,'^https?://[^ ]+')
  AND date_diff('day',r.review_date,s.as_of) BETWEEN 0 AND s.review_max_age_days
  AND r.industry_status='pass' AND r.social_status='pass' AND r.core_earnings_status='pass'
  AND regexp_matches(r.industry_source_url,'^https?://[^ ]+')
  AND regexp_matches(r.social_source_url,'^https?://[^ ]+')
  AND regexp_matches(r.core_earnings_source_url,'^https?://[^ ]+');

-- Historical continuation uses revenue/expectation gates only; today's
-- valuation, social review and operating-quality gate select the initial set.
CREATE OR REPLACE VIEW history_quarters AS
SELECT m.cik,m.ticker,m.period_end,m.announcement_date,s.year,
       CASE WHEN m.announcement_date IS NULL OR m.growth_pct IS NULL THEN 'unknown'
            WHEN m.growth_pct<s.growth_floor OR m.status='miss' THEN 'miss'
            WHEN m.status='pass' THEN 'pass' ELSE 'unknown' END AS quarter_status
FROM consensus_matches m CROSS JOIN settings s;
