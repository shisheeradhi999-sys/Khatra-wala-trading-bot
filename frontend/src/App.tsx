import {
  Activity,
  AlertOctagon,
  BarChart3,
  Bell,
  ChevronDown,
  ChevronLeft,
  ChevronRight,
  CircleHelp,
  Coins,
  Database,
  ExternalLink,
  Eye,
  FileWarning,
  FlaskConical,
  Gauge,
  LayoutDashboard,
  LockKeyhole,
  LogOut,
  Menu,
  RefreshCw,
  RadioTower,
  Search,
  Settings2,
  ShieldAlert,
  ShieldCheck,
  Sparkles,
  Wallet,
  X,
} from "lucide-react";
import { AnimatePresence, motion } from "framer-motion";
import {
  Area,
  AreaChart,
  CartesianGrid,
  ResponsiveContainer,
  Tooltip as RechartsTooltip,
  XAxis,
  YAxis,
} from "recharts";
import {
  ColorType,
  CandlestickSeries,
  createChart,
  LineSeries,
  type IChartApi,
  type UTCTimestamp,
} from "lightweight-charts";
import {
  Fragment,
  type FormEvent,
  type ReactNode,
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
} from "react";

type JsonObject = { [key: string]: unknown };
type PageId = "overview" | "discovery" | "research" | "narratives" | "studio" | "portfolio" | "wallets" | "models" | "settings";
type PanelStatus = "loading" | "ready" | "error";
type PanelData = { status: PanelStatus; value?: unknown; error?: string; loadedAt?: number };
type PanelSpec = { id: string; title: string; description: string; path: string };

const MENU: { id: PageId; label: string; icon: typeof LayoutDashboard; group?: string }[] = [
  { id: "overview", label: "Overview", icon: LayoutDashboard, group: "Workspace" },
  { id: "discovery", label: "Token discovery", icon: Search },
  { id: "research", label: "Strategy research", icon: Sparkles },
  { id: "narratives", label: "Narrative intelligence", icon: RadioTower },
  { id: "studio", label: "Strategy Studio", icon: FlaskConical, group: "Research lab" },
  { id: "portfolio", label: "Paper portfolios", icon: Wallet, group: "Paper lab" },
  { id: "wallets", label: "Wallet intelligence", icon: Activity, group: "Intelligence" },
  { id: "models", label: "Models & datasets", icon: BarChart3 },
  { id: "settings", label: "Providers & settings", icon: Settings2, group: "System" },
];

const HEADER_PANELS: PanelSpec[] = [
  { id: "status", title: "Runtime status", description: "Scanner and background task health", path: "/status" },
  { id: "providers", title: "Provider health", description: "Latest observed provider checks", path: "/providers/health" },
];

const specsFor = (page: PageId, mode: string): PanelSpec[] => {
  const researchMode = encodeURIComponent(mode);
  const lists: Record<PageId, PanelSpec[]> = {
    overview: [
      ...HEADER_PANELS,
      { id: "portfolio", title: "Strict paper ledger", description: "Persisted paper account values", path: "/portfolio" },
      { id: "history", title: "Performance history", description: "Persisted points only", path: "/performance/history" },
      { id: "summary", title: "Research summary", description: "Strict and shadow research, reported separately", path: "/research/summary" },
      { id: "ml", title: "Learning status", description: "Model artifacts and forward evaluation", path: "/research/ml" },
    ],
    discovery: [
      { id: "opportunities", title: "Ranked opportunities", description: "Evidence scores are not profit probabilities", path: "/opportunities?limit=80&compact=true" },
      { id: "tokens", title: "Recent discoveries", description: "Most recently observed token records", path: "/tokens?limit=80&compact=true" },
      { id: "events", title: "Event stream history", description: "Persisted events returned by the API", path: "/events?limit=30" },
    ],
    research: [
      { id: "shortlist", title: "Research watchlist", description: "Forward outcomes are hypothetical marks", path: `/research/shortlist?limit=30&mode=${researchMode}` },
      { id: "candidates", title: "Evaluated candidates", description: "Includes rejection and coverage evidence", path: `/research/candidates?limit=80&mode=${researchMode}` },
      { id: "strategies", title: "Strategy comparison", description: "Independent strategy observations", path: `/research/strategy-comparison?mode=${researchMode}` },
      { id: "baseline", title: "Ranking vs discovery baseline", description: "Matched chronology and evidence coverage", path: `/research/ranking-comparison?mode=${researchMode}` },
      { id: "missed", title: "Missed opportunity review", description: "Retrospective only; not an executable return", path: `/research/missed-opportunities?mode=${researchMode}&horizon_minutes=60&limit=30` },
      { id: "thresholds", title: "Walk-forward thresholds", description: "Only held-out thresholds are shown", path: `/research/walk-forward-thresholds?mode=${researchMode}` },
      { id: "knowledge", title: "Trader technique sources", description: "Reviewed public references and limitations; no source claim is treated as HAISE performance", path: "/research/knowledge" },
      { id: "candle-replay", title: "Historical chart-rule replay", description: "One-minute observed trade-price marks, compared with matched random entries", path: "/research/candle-replay" },
      { id: "quote-execution", title: "Size-specific quote research", description: "Keyless Jupiter two-sided quote observations; no fills or sellability proof", path: "/research/quote-execution" },
    ],
    narratives: [
      { id: "narrative-status", title: "Social source status", description: "Provider checks, configured sources, freshness, and resource guards", path: "/narratives/status" },
      { id: "narrative-catalysts", title: "Recent catalysts", description: "Non-stale public posts and news items; identity and token association are unverified", path: "/narratives/catalysts?limit=60" },
      { id: "narrative-trends", title: "Emerging topic counts", description: "Observed keyword tags, not a calibrated impact score", path: "/narratives/trending" },
      { id: "narrative-hypotheses", title: "Preregistered hypotheses A–F", description: "A is primary; B–F remain exploratory and await prospective coverage", path: "/narratives/hypotheses" },
      { id: "narrative-edge", title: "Forward narrative outcomes", description: "Time-aligned market marks and missingness; never executable P/L", path: "/narratives/edge" },
      { id: "narrative-paper", title: "Narrative paper ledger", description: "Independent 1 SOL samples per exit policy, with simulated entries, costs and locked inventory", path: "/narratives/paper" },
    ],
    studio: [],
    portfolio: [
      { id: "strict", title: "Strict paper positions", description: "Safety-gated application paper book", path: "/positions" },
      { id: "shadow-books", title: "Experimental shadow portfolios", description: "Isolated hypothetical strategy accounts", path: "/research/portfolios" },
      { id: "strict-performance", title: "Strict paper performance", description: "Realized paper P/L only", path: "/performance" },
      { id: "orders", title: "Paper order ledger", description: "No live order submission is available", path: "/orders" },
    ],
    wallets: [
      { id: "wallets", title: "Public wallet watchlist", description: "Read-only public-address monitoring", path: "/wallets" },
      { id: "associations", title: "Wallet associations", description: "Evidence is indicative, not proof of coordination", path: "/wallet-associations" },
    ],
    models: [
      { id: "ml", title: "Training & model registry", description: "Actual saved experiments and validation reports", path: "/research/ml" },
      { id: "capabilities", title: "Data and risk capabilities", description: "Unavailable checks remain unavailable", path: "/research/capabilities" },
      { id: "blockers", title: "Research blockers", description: "Missing evidence and coverage gaps", path: "/research/blockers" },
      { id: "thresholds", title: "Forward validation", description: "Chronological evaluation status", path: "/research/walk-forward-thresholds" },
    ],
    settings: [
      { id: "providers", title: "Provider connectivity", description: "No credential values are displayed", path: "/providers/health" },
      { id: "configuration", title: "Local configuration", description: "Credential fields are masked by the API", path: "/configuration" },
      { id: "setup", title: "Setup status", description: "Configured flags only; secret values are never rendered", path: "/configuration/setup" },
      { id: "readiness", title: "Readiness and safety gates", description: "Strict entry readiness is separate from research scores", path: "/readiness" },
    ],
  };
  return lists[page];
};

function objectOf(value: unknown): JsonObject {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? (value as JsonObject) : {};
}

function redactObject(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(redactObject);
  if (!value || typeof value !== "object") return value;
  const result: JsonObject = {};
  for (const [key, child] of Object.entries(value as JsonObject)) {
    if (typeof child === "boolean" && key.endsWith("_configured")) {
      result[key] = child;
    } else if (/api.?key|bot.?token|private.?key|secret|password|seed.?phrase|database.?url|rpc.?url/i.test(key)) {
      result[key] = "[hidden]";
    } else {
      result[key] = redactObject(child);
    }
  }
  return result;
}

function safeError(error: unknown): string {
  const raw = error instanceof Error ? error.message : "Request failed";
  return raw
    .replace(/https?:\/\/[^\s"']+/gi, "provider endpoint")
    .replace(/(?:Bearer\s+)?[A-Za-z0-9_-]{40,}/g, "[redacted]")
    .slice(0, 220);
}

async function requestJson(path: string, token: string, options: RequestInit = {}): Promise<unknown> {
  const controller = new AbortController();
  const externalSignal = options.signal;
  const abortFromCaller = () => controller.abort();
  if (externalSignal?.aborted) controller.abort();
  else externalSignal?.addEventListener("abort", abortFromCaller, { once: true });
  const timer = window.setTimeout(() => controller.abort(), 8_000);
  const headers = new Headers(options.headers);
  headers.set("Accept", "application/json");
  headers.set("Authorization", `Bearer ${token}`);
  if (options.body) headers.set("Content-Type", "application/json");
  try {
    const response = await fetch(path, {
      ...options,
      cache: "no-store",
      signal: controller.signal,
      headers,
    });
    if (!response.ok) {
      if (response.status === 401) throw new Error("Authentication rejected (HTTP 401). Re-enter the local API control token.");
      let detail = response.statusText;
      try {
        const payload = objectOf(await response.json());
        if (typeof payload.detail === "string") detail = payload.detail;
      } catch {
        // Do not echo arbitrary response bodies into the dashboard.
      }
      throw new Error(`HTTP ${response.status}: ${detail}`);
    }
    return response.status === 204 ? null : await response.json();
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") throw new Error("Panel request timed out; other panels remain available.");
    throw error;
  } finally {
    window.clearTimeout(timer);
    externalSignal?.removeEventListener("abort", abortFromCaller);
  }
}

function toRows(value: unknown): JsonObject[] {
  if (Array.isArray(value)) return value.filter((item) => item && typeof item === "object") as JsonObject[];
  const object = objectOf(value);
  for (const [key, child] of Object.entries(object)) {
    if (/items|rows|tokens|entries|candidates|positions|portfolios|events|orders|results|wallets|records|opportunities|providers|policies/i.test(key) && Array.isArray(child)) {
      return (child as unknown[]).filter((item) => item && typeof item === "object") as JsonObject[];
    }
  }
  return [];
}

function scalar(value: unknown): value is string | number | boolean {
  return value === null || ["string", "number", "boolean"].includes(typeof value);
}

function printable(value: unknown): string {
  if (value === null || value === undefined || value === "") return "Unavailable";
  if (typeof value === "number") return Number.isFinite(value) ? value.toLocaleString(undefined, { maximumFractionDigits: 5 }) : "Unavailable";
  if (typeof value === "boolean") return value ? "Yes" : "No";
  if (typeof value === "string") return value.length > 96 ? `${value.slice(0, 93)}…` : value;
  return JSON.stringify(redactObject(value));
}

function labelize(key: string): string {
  return key.replaceAll("_", " ").replace(/\b[a-z]/g, (letter) => letter.toUpperCase());
}

function candidateTitle(row: JsonObject): string {
  const name = row.symbol ?? row.token_symbol ?? row.name ?? row.token_name ?? row.portfolio_id ?? row.policy ?? row.strategy_id ?? row.mint ?? row.address ?? "Observed record";
  return String(name);
}

function firstNumeric(value: JsonObject, keys: string[]): number | null {
  for (const key of keys) {
    const found = value[key];
    if (typeof found === "number" && Number.isFinite(found)) return found;
  }
  return null;
}

const MAIN_METRICS: [string, string[], string][] = [
  ["Estimated equity", ["estimated_equity_sol", "equity_sol"], "SOL"],
  ["Available balance", ["available_balance_sol"], "SOL"],
  ["Realized P/L", ["realized_pnl_sol", "net_realized_pnl_sol"], "SOL"],
  ["Unrealized P/L", ["unrealized_pnl_sol"], "SOL"],
  ["Open exposure", ["open_exposure_sol", "reserved_balance_sol"], "SOL"],
  ["Drawdown", ["max_drawdown_sol", "maximum_realized_drawdown_sol"], "SOL"],
];

function Metric({ title, value, suffix, tone }: { title: string; value: unknown; suffix?: string; tone?: string }) {
  const positive = typeof value === "number" && value > 0;
  const negative = typeof value === "number" && value < 0;
  return (
    <div className="metric-card">
      <div className="metric-label">{title}</div>
      <div className={`metric-value ${tone ?? (positive ? "tone-positive" : negative ? "tone-negative" : "")}`}>
        {printable(value)}{suffix && value !== null && value !== undefined ? <span className="metric-unit"> {suffix}</span> : null}
      </div>
    </div>
  );
}

function IconButton({ title, onClick, children, className = "" }: { title: string; onClick: () => void; children: ReactNode; className?: string }) {
  return <button type="button" className={`icon-button ${className}`} title={title} aria-label={title} onClick={onClick}>{children}</button>;
}

function LineChart({ data, height = 190 }: { data: { time: UTCTimestamp; value: number }[]; height?: number }) {
  const element = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (!element.current || data.length < 2) return;
    let chart: IChartApi | undefined;
    try {
      chart = createChart(element.current, {
        width: element.current.clientWidth,
        height,
        layout: { background: { type: ColorType.Solid, color: "#111019" }, textColor: "#858296", fontFamily: "Inter, Segoe UI, sans-serif" },
        grid: { vertLines: { color: "rgba(255,255,255,.035)" }, horzLines: { color: "rgba(255,255,255,.05)" } },
        rightPriceScale: { borderColor: "rgba(255,255,255,.08)" },
        timeScale: { borderColor: "rgba(255,255,255,.08)", timeVisible: true, secondsVisible: false },
        crosshair: { vertLine: { color: "rgba(168,139,255,.35)" }, horzLine: { color: "rgba(168,139,255,.25)" } },
      });
      const line = chart.addSeries(LineSeries, { color: "#a78bfa", lineWidth: 2, priceLineVisible: false, lastValueVisible: true });
      const sorted = [...data].sort((a, b) => Number(a.time) - Number(b.time));
      const unique = sorted.filter((point, index) => index === 0 || point.time !== sorted[index - 1].time);
      line.setData(unique);
      chart.timeScale().fitContent();
      const observer = new ResizeObserver(() => {
        if (element.current && chart) chart.applyOptions({ width: element.current.clientWidth });
      });
      observer.observe(element.current);
      return () => { observer.disconnect(); chart?.remove(); };
    } catch {
      chart?.remove();
    }
  }, [data, height]);
  if (data.length < 2) return <div className="chart-empty"><Activity size={16} /> Two or more persisted price observations are needed to draw this chart.</div>;
  return <div className="tv-chart" ref={element} style={{ height }} aria-label="Observed price history" />;
}

function CandleChart({ data, height = 210 }: { data: { time: UTCTimestamp; open: number; high: number; low: number; close: number }[]; height?: number }) {
  const element = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (!element.current || data.length < 1) return;
    let chart: IChartApi | undefined;
    try {
      chart = createChart(element.current, {
        width: element.current.clientWidth,
        height,
        layout: { background: { type: ColorType.Solid, color: "#111019" }, textColor: "#918b9f", fontFamily: "Inter, sans-serif", fontSize: 10 },
        grid: { vertLines: { color: "rgba(255,255,255,.035)" }, horzLines: { color: "rgba(255,255,255,.045)" } },
        rightPriceScale: { borderColor: "rgba(255,255,255,.08)" },
        timeScale: { borderColor: "rgba(255,255,255,.08)", timeVisible: true, secondsVisible: false },
        crosshair: { vertLine: { color: "rgba(167,139,250,.35)" }, horzLine: { color: "rgba(167,139,250,.35)" } },
      });
      const series = chart.addSeries(CandlestickSeries, {
        upColor: "#42c98a", downColor: "#ef6679", borderUpColor: "#42c98a", borderDownColor: "#ef6679",
        wickUpColor: "#42c98a", wickDownColor: "#ef6679", priceLineVisible: false,
      });
      const sorted = [...data].sort((a, b) => Number(a.time) - Number(b.time));
      const unique = sorted.filter((bar, index) => index === 0 || bar.time !== sorted[index - 1].time);
      series.setData(unique);
      chart.timeScale().fitContent();
      const observer = new ResizeObserver(() => {
        if (element.current && chart) chart.applyOptions({ width: element.current.clientWidth });
      });
      observer.observe(element.current);
      return () => { observer.disconnect(); chart?.remove(); };
    } catch {
      chart?.remove();
    }
  }, [data, height]);
  if (!data.length) return <div className="chart-empty"><Activity size={16} /> No completed source candles are available for this pool and timeframe.</div>;
  return <div className="tv-chart" ref={element} style={{ height }} aria-label="Completed DEX OHLCV candles" />;
}

function PerformanceChart({ value }: { value: unknown }) {
  const rows = toRows(value);
  const points = rows.map((row) => {
    const amount = firstNumeric(row, ["equity_sol", "balance_sol", "realized_pnl_sol", "pnl_sol", "value_sol"]);
    const stamp = row.occurred_at ?? row.observed_at ?? row.timestamp ?? row.created_at;
    if (amount === null || typeof stamp !== "string") return null;
    const at = Date.parse(stamp);
    return Number.isFinite(at) ? { time: new Date(at).toLocaleDateString(undefined, { month: "short", day: "numeric" }), value: amount } : null;
  }).filter((item): item is { time: string; value: number } => item !== null);
  if (points.length < 2) return <div className="chart-empty"><BarChart3 size={17} /> No persisted performance series is available yet.</div>;
  return (
    <div className="area-chart">
      <ResponsiveContainer width="100%" height="100%">
        <AreaChart data={points} margin={{ top: 8, right: 8, left: -16, bottom: 0 }}>
          <defs><linearGradient id="purpleArea" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stopColor="#9a7afc" stopOpacity={0.32} /><stop offset="95%" stopColor="#9a7afc" stopOpacity={0} /></linearGradient></defs>
          <CartesianGrid stroke="rgba(255,255,255,.05)" vertical={false} />
          <XAxis dataKey="time" tick={{ fill: "#777488", fontSize: 10 }} axisLine={false} tickLine={false} />
          <YAxis tick={{ fill: "#777488", fontSize: 10 }} axisLine={false} tickLine={false} />
          <RechartsTooltip contentStyle={{ background: "#171521", border: "1px solid #39334e", borderRadius: 10, color: "#eeecf6" }} />
          <Area type="monotone" dataKey="value" stroke="#a78bfa" strokeWidth={2} fill="url(#purpleArea)" connectNulls={false} />
        </AreaChart>
      </ResponsiveContainer>
    </div>
  );
}

function ObjectSummary({ value }: { value: unknown }) {
  const object = objectOf(value);
  const entries = Object.entries(object).filter(([key]) => !/api.?key|bot.?token|private.?key|secret|password|seed.?phrase|database.?url|rpc.?url/i.test(key));
  const primitive = entries.filter(([, child]) => scalar(child)).slice(0, 8);
  if (!entries.length) return <div className="empty-state">No records were returned by this endpoint.</div>;
  return (
    <>
      {primitive.length ? <div className="summary-grid">{primitive.map(([key, child]) => <Metric key={key} title={labelize(key)} value={child} />)}</div> : null}
      <details className="json-details">
        <summary><Eye size={14} /> Inspect returned evidence <ChevronDown size={13} /></summary>
        <pre>{JSON.stringify(redactObject(value), null, 2)}</pre>
      </details>
    </>
  );
}

function LearningOverview({ value }: { value: unknown }) {
  const root = objectOf(value);
  const learning = objectOf(root.learning);
  if (!Object.keys(learning).length) return null;
  const forward = objectOf(learning.forward_metrics);
  const marks = objectOf(forward.marked_outcomes);
  const runtime = objectOf(root.learning_runtime);
  const hypotheses = Array.isArray(learning.research_hypotheses)
    ? learning.research_hypotheses.filter((item): item is JsonObject => !!item && typeof item === "object")
    : [];
  return (
    <section className="learning-overview" aria-label="Autonomous learning evidence">
      <div className="research-callout"><Sparkles size={15} /><div><b>Forward learning review · {printable(learning.learning_status)}</b><span>Unknown exits are excluded. Curve marks are hypothetical and do not establish executable returns.</span></div></div>
      <div className="summary-grid">
        <Metric title="Recent marked outcomes" value={marks.count} />
        <Metric title="Mean marked return" value={marks.mean_mark_return} suffix="mark" />
        <Metric title="Median marked return" value={marks.median_mark_return} suffix="mark" />
        <Metric title="Observation PF proxy" value={marks.observation_profit_factor_proxy} />
        <Metric title="Prediction MAE" value={marks.mean_absolute_prediction_error} />
        <Metric title="Brier skill vs base rate" value={marks.brier_skill_vs_observed_base_rate} />
        <Metric title="Unselected mean mark" value={objectOf(forward.unchosen_marked_outcomes).mean_mark_return} suffix="mark" />
        <Metric title="Matured but unavailable" value={forward.unavailable_or_reserve_blocked_count} />
        <Metric title="Model maintenance" value={objectOf(root.maintenance).status} />
        <Metric title="Last training phase" value={objectOf(root.progress).phase} />
      </div>
      <div className="learning-meta">Loop: {printable(runtime.state)} · Telegram update: {printable(runtime.last_notification_status)} · Model: {printable(learning.active_model_status)} · {hypotheses.length} evidence-based research hypotheses · promotion: {printable(objectOf(learning.promotion_policy).status)}</div>
      {hypotheses.length ? <details className="json-details"><summary><Eye size={14} /> Review current research hypotheses <ChevronDown size={13} /></summary><div className="learning-hypotheses">{hypotheses.slice(0, 8).map((item) => <article key={String(item.id)}><b>{printable(item.id)}</b><span>{printable(item.statement)}</span><small>Next test: {printable(item.next_test)}</small></article>)}</div></details> : null}
    </section>
  );
}

function formatReturnPercent(value: unknown): string {
  return typeof value === "number" && Number.isFinite(value) ? `${(value * 100).toFixed(2)}%` : "Unknown";
}

function CandleReplaySummary({ value }: { value: unknown }) {
  const root = objectOf(value);
  const report = objectOf(root.report);
  if (root.status !== "report_available" || !Object.keys(report).length) {
    return <div className="empty-state">{printable(root.message ?? "No historical candle replay report is available.")}</div>;
  }
  const definitions = objectOf(objectOf(report.experiment).rules);
  const results = objectOf(report.results_by_rule_and_period);
  const intervals = objectOf(objectOf(report.statistical_uncertainty).held_out_test_by_rule);
  const coverage = objectOf(report.coverage);
  return (
    <div className="candle-replay-summary">
      <div className="research-callout amber-callout"><ShieldAlert size={15} /><div><b>Exploratory historical marks · no strategy qualified</b><span>Observed trade-price marks use a fee proxy. They do not prove executable size, sellability, or forward returns.</span></div></div>
      <div className="candle-replay-meta">{printable(coverage.one_minute_trade_price_candles)} one-minute bars · {printable(coverage.distinct_tokens_with_candles)} tokens · chronological held-out test · 5-minute marked exit</div>
      <div className="candle-rule-grid">
        {Object.entries(definitions).map(([rule, definition]) => {
          const test = objectOf(objectOf(results[rule]).test);
          const strategy = objectOf(test.strategy);
          const random = objectOf(test.matched_random);
          const uncertainty = objectOf(intervals[rule]);
          const meanInterval = objectOf(uncertainty.test_strategy_mean_return_95pct_token_bootstrap);
          const pairedInterval = objectOf(uncertainty.test_paired_strategy_minus_random_mean_95pct_token_bootstrap);
          const mean = strategy.fee_adjusted_mark_mean_return;
          const paired = test.paired_strategy_minus_random_mean_mark_return;
          const meanTone = typeof mean === "number" ? mean >= 0 ? "tone-positive" : "tone-negative" : undefined;
          const pairedTone = typeof paired === "number" ? paired >= 0 ? "tone-positive" : "tone-negative" : undefined;
          return (
            <article className="candle-rule-card" key={rule}>
              <div className="candle-rule-title">{labelize(rule)}</div>
              <p>{printable(definition)}</p>
              <div className="summary-grid">
                <Metric title="Test mean · fee proxy" value={formatReturnPercent(mean)} tone={meanTone} />
                <Metric title="Test median · fee proxy" value={formatReturnPercent(strategy.fee_adjusted_mark_median_return)} />
                <Metric title="Matched random mean" value={formatReturnPercent(random.fee_adjusted_mark_mean_return)} />
                <Metric title="Strategy − random" value={formatReturnPercent(paired)} tone={pairedTone} />
                <Metric title="Mark outcomes / signals" value={`${printable(strategy.fee_proxy_mark_outcomes)} / ${printable(strategy.independent_token_signals)}`} />
                <Metric title="Profit factor · marks" value={printable(strategy.fee_adjusted_mark_profit_factor)} />
              </div>
              <div className="candle-intervals">
                <span>Mean 95% bootstrap interval: {formatReturnPercent(meanInterval.lower_95)} to {formatReturnPercent(meanInterval.upper_95)}</span>
                <span>Paired edge interval: {formatReturnPercent(pairedInterval.lower_95)} to {formatReturnPercent(pairedInterval.upper_95)}</span>
              </div>
            </article>
          );
        })}
      </div>
    </div>
  );
}

function DataRows({ rows, onOpenToken, onRemoveWallet, removing }: {
  rows: JsonObject[]; onOpenToken?: (mint: string) => void; onRemoveWallet?: (address: string) => void; removing?: string | null;
}) {
  if (!rows.length) return <div className="empty-state">No rows were returned for this view. This is an observed empty result, not a simulated record.</div>;
  return (
    <div className="records-list">
      {rows.slice(0, 80).map((row, index) => {
        const mint = typeof row.mint === "string" ? row.mint : "";
        const address = typeof row.address === "string" ? row.address : "";
        const title = candidateTitle(row);
        const key = String(row.id ?? row.fingerprint ?? row.mint ?? row.address ?? row.portfolio_id ?? `${index}`);
        const ordinaryFields = Object.entries(row).filter(([name, value]) =>
          !/api.?key|bot.?token|private.?key|secret|password|seed.?phrase|database.?url|rpc.?url/i.test(name) && scalar(value),
        ).filter(([name]) => !["id", "mint", "address", "symbol", "name", "token_name", "token_symbol"].includes(name)).slice(0, 5);
        const displayKeys = typeof row.health_state === "string"
          ? ["health_state", "last_error_code", "last_success_at", "last_failure_at", "consecutive_failures"]
          : typeof row.policy === "string"
            ? ["cash_sol", "realized_sol", "entries", "closed", "locked"]
            : [];
        const fields = displayKeys.length ? displayKeys.filter((name) => row[name] != null).map((name) => [name, row[name]] as const) : ordinaryFields;
        const nested = Object.fromEntries(Object.entries(row).filter(([name, value]) =>
          !/api.?key|bot.?token|private.?key|secret|password|seed.?phrase|database.?url|rpc.?url/i.test(name) && value !== null && typeof value === "object",
        ));
        return (
          <article className="record-row" key={key}>
            <div className="record-main">
              <div className="record-title" title={title}>{title}</div>
              {mint ? <code className="record-address">{mint}</code> : address ? <code className="record-address">{address}</code> : null}
              {fields.length ? <div className="record-fields">{fields.map(([field, value]) => <span key={field}><b>{labelize(field)}</b> {printable(value)}</span>)}</div> : null}
              {Object.keys(nested).length ? <details className="row-details"><summary>Evidence breakdown</summary><pre>{JSON.stringify(redactObject(nested), null, 2)}</pre></details> : null}
            </div>
            <div className="record-actions">
              {mint && onOpenToken ? <button className="text-action" onClick={() => onOpenToken(mint)}>Inspect <ExternalLink size={13} /></button> : null}
              {address && onRemoveWallet ? <button className="remove-action" disabled={removing === address} onClick={() => onRemoveWallet(address)} aria-label={`Stop tracking ${address}`}>{removing === address ? "Removing…" : "Remove"}</button> : null}
            </div>
          </article>
        );
      })}
    </div>
  );
}

function ApiPanel({ spec, data, onRefresh, onOpenToken, onRemoveWallet }: {
  spec: PanelSpec; data: PanelData | undefined; onRefresh: () => void; onOpenToken?: (mint: string) => void; onRemoveWallet?: (address: string) => void;
}) {
  const value = data?.value;
  const rows = toRows(value);
  return (
    <section className="panel-card" aria-label={spec.title}>
      <div className="panel-heading">
        <div><div className="panel-title">{spec.title}</div><div className="panel-description">{spec.description}</div></div>
        <div className="panel-tools">
          <span className={`panel-indicator ${data?.status ?? "loading"}`} title={data?.status === "ready" ? "Data received" : data?.status === "error" ? "Request failed" : "Loading"} />
          <IconButton title={`Refresh ${spec.title}`} onClick={onRefresh}><RefreshCw size={14} /></IconButton>
        </div>
      </div>
      <div className="panel-body">
        {data?.status === "ready" && spec.id === "ml" ? <LearningOverview value={value} /> : null}
        {data?.status === "ready" && spec.id === "candle-replay" ? <CandleReplaySummary value={value} /> : null}
        {data?.status === "ready" && spec.id === "narrative-paper" ? <div className="notice-line" role="status">
          {objectOf(value).global_entry_blocked === true ? "Existing paper protections are blocking new entries. " : "Candidates must pass every mandatory entry check. "}
          {objectOf(value).sellability_verifier_configured === false ? "Independent sellability verification is unconfigured. " : ""}
          {`Registered candidates: ${printable(objectOf(value).registered_candidates)}.`}
        </div> : null}
        {(!data || data.status === "loading") && value === undefined ? <div className="skeleton-stack"><div className="skeleton" /><div className="skeleton short" /><div className="skeleton" /></div> : null}
        {data?.status === "error" ? <div className="error-inline"><FileWarning size={16} /><span>{data.error ?? "This panel could not load."}</span><button className="text-action" onClick={onRefresh}>Retry</button></div> : null}
        {data?.status === "ready" && spec.id !== "candle-replay" && Array.isArray(value) ? <DataRows rows={rows} onOpenToken={onOpenToken} onRemoveWallet={onRemoveWallet} /> : null}
        {data?.status === "ready" && spec.id !== "candle-replay" && value && !Array.isArray(value) ? rows.length ? <><DataRows rows={rows} onOpenToken={onOpenToken} onRemoveWallet={onRemoveWallet} /><details className="json-details"><summary><Eye size={14} /> Inspect response <ChevronDown size={13} /></summary><pre>{JSON.stringify(redactObject(value), null, 2)}</pre></details></> : <ObjectSummary value={value} /> : null}
        {data?.status === "ready" && spec.id !== "candle-replay" && value === null ? <div className="empty-state">The endpoint returned no value.</div> : null}
      </div>
      <div className="panel-foot">{data?.loadedAt ? `Updated ${new Date(data.loadedAt).toLocaleTimeString()}` : "Waiting for API response"}</div>
    </section>
  );
}

function TokenModal({ mint, token, onClose }: { mint: string; token: string; onClose: () => void }) {
  const [detail, setDetail] = useState<PanelData>();
  const [observations, setObservations] = useState<PanelData>();
  const [technical, setTechnical] = useState<PanelData>();
  const [timeframe, setTimeframe] = useState("1m");
  useEffect(() => {
    const controller = new AbortController();
    setDetail({ status: "loading" });
    setObservations({ status: "loading" });
    requestJson(`/tokens/${encodeURIComponent(mint)}`, token, { signal: controller.signal })
      .then((value) => setDetail({ status: "ready", value, loadedAt: Date.now() }))
      .catch((error) => { if (!controller.signal.aborted) setDetail({ status: "error", error: safeError(error) }); });
    requestJson(`/tokens/${encodeURIComponent(mint)}/observations?limit=150`, token, { signal: controller.signal })
      .then((value) => setObservations({ status: "ready", value, loadedAt: Date.now() }))
      .catch((error) => { if (!controller.signal.aborted) setObservations({ status: "error", error: safeError(error) }); });
    return () => controller.abort();
  }, [mint, token]);
  useEffect(() => {
    const controller = new AbortController();
    setTechnical({ status: "loading" });
    requestJson(`/tokens/${encodeURIComponent(mint)}/technical-analysis?timeframe=${encodeURIComponent(timeframe)}&limit=100`, token, { signal: controller.signal })
      .then((value) => setTechnical({ status: "ready", value, loadedAt: Date.now() }))
      .catch((error) => { if (!controller.signal.aborted) setTechnical({ status: "error", error: safeError(error) }); });
    return () => controller.abort();
  }, [mint, timeframe, token]);
  const points = useMemo(() => {
    return toRows(observations?.value).flatMap((row) => {
      const vals = objectOf(row.observed_values);
      const derived = objectOf(row.derived_metrics);
      const curve = objectOf(vals.pump_curve ?? derived.pump_curve);
      const price = firstNumeric(curve, ["price_sol_estimate"]);
      const stamp = row.source_timestamp ?? row.observed_at;
      if (!price || price <= 0 || typeof stamp !== "string") return [];
      const time = Math.floor(Date.parse(stamp) / 1000);
      if (!Number.isFinite(time)) return [];
      return [{ time: time as UTCTimestamp, value: price }];
    });
  }, [observations]);
  const detailObject = objectOf(detail?.value);
  const tokenObject = objectOf(detailObject.token);
  const risk = objectOf(detailObject.latest_observation);
  const technicalObject = objectOf(technical?.value);
  const analysis = objectOf(technicalObject.analysis);
  const candleRows = toRows(technicalObject.candles).flatMap((row) => {
    const time = Number(row.time);
    const open = firstNumeric(row, ["open"]); const high = firstNumeric(row, ["high"]);
    const low = firstNumeric(row, ["low"]); const close = firstNumeric(row, ["close"]);
    if (![time, open, high, low, close].every(Number.isFinite) || !row.completed) return [];
    return [{ time: time as UTCTimestamp, open: open!, high: high!, low: low!, close: close! }];
  });
  return (
    <div className="modal-backdrop" role="presentation" onMouseDown={(event) => { if (event.target === event.currentTarget) onClose(); }}>
      <motion.div className="token-modal" role="dialog" aria-modal="true" aria-label="Token intelligence" initial={{ opacity: 0, y: 12 }} animate={{ opacity: 1, y: 0 }}>
        <div className="modal-head"><div><div className="eyebrow">Token intelligence</div><h2>{String(tokenObject.symbol ?? tokenObject.name ?? "Observed token")}</h2><code>{mint}</code></div><IconButton title="Close token details" onClick={onClose}><X size={17} /></IconButton></div>
        <div className="modal-grid">
          <div className="modal-chart">
            <div className="panel-title">Observed price in SOL</div><div className="muted-small">Persisted source observations; gaps are not interpolated.</div><LineChart data={points} />
            <div className="technical-chart-heading"><div><div className="panel-title">DEX OHLCV and technical analysis</div><div className="muted-small">GeckoTerminal completed candles · USD · marks are not proof of executable liquidity.</div></div>
              <label className="timeframe-select"><span>Interval</span><select aria-label="Candlestick timeframe" value={timeframe} onChange={(event) => setTimeframe(event.target.value)}><option value="1m">1 minute</option><option value="5m">5 minutes</option><option value="15m">15 minutes</option><option value="1h">1 hour</option><option value="4h">4 hours</option><option value="1d">Daily</option></select></label>
            </div>
            {technical?.status === "loading" ? <div className="skeleton" /> : null}
            {technical?.status === "error" ? <div className="error-inline"><FileWarning size={14} /><span>{technical.error}</span></div> : null}
            {technical?.status === "ready" ? <><div className="muted-small">{String(technicalObject.bar_count ?? 0)} completed bars · {String(analysis.status ?? "unknown")} · Source {String(technicalObject.source ?? "unavailable")}</div><CandleChart data={candleRows} />
              <div className="panel-title technical-subhead">Indicators (null means insufficient history)</div><ObjectSummary value={analysis.indicators} />
              <div className="panel-title technical-subhead">Pattern checks (descriptive heuristics)</div><ObjectSummary value={analysis.pattern_checks} /></> : null}
          </div>
          <section className="panel-card modal-evidence"><div className="panel-title">Latest risk and market evidence</div>
            {detail?.status === "error" ? <div className="error-inline">{detail.error}</div> : <ObjectSummary value={{ token: tokenObject, market_data: detailObject.market_data, latest_observation: risk }} />}
            {observations?.status === "error" ? <div className="error-inline">{observations.error}</div> : null}
          </section>
        </div>
      </motion.div>
    </div>
  );
}

function WalletManager({ data, token, onChanged }: { data: PanelData | undefined; token: string; onChanged: () => void }) {
  const [address, setAddress] = useState("");
  const [busy, setBusy] = useState(false);
  const [notice, setNotice] = useState("");
  const rows = toRows(data?.value);
  const add = async (event: FormEvent) => {
    event.preventDefault();
    if (!address.trim()) return;
    setBusy(true); setNotice("");
    try {
      await requestJson("/wallets", token, { method: "POST", body: JSON.stringify({ address: address.trim() }) });
      setAddress(""); setNotice("Public wallet added to the read-only watchlist."); onChanged();
    } catch (error) { setNotice(safeError(error)); }
    finally { setBusy(false); }
  };
  return (
    <section className="panel-card wallet-manager">
      <div className="panel-heading"><div><div className="panel-title">Public wallet tracker</div><div className="panel-description">Only public addresses; observations do not imply complete profit history.</div></div><Wallet size={17} /></div>
      <form className="wallet-form" onSubmit={add}><label htmlFor="wallet-address">Add a public Solana address</label><div className="input-action"><input id="wallet-address" value={address} onChange={(event) => setAddress(event.target.value)} placeholder="Base58 public address" minLength={32} maxLength={44} autoComplete="off" spellCheck={false} /><button className="button-primary" disabled={busy || address.trim().length < 32}>{busy ? "Adding…" : "Add wallet"}</button></div></form>
      {notice ? <div className="notice-line" role="status">{notice}</div> : null}
      <DataRows rows={rows} onRemoveWallet={async (value) => {
        try { await requestJson(`/wallets/${encodeURIComponent(value)}`, token, { method: "DELETE" }); onChanged(); }
        catch (error) { setNotice(safeError(error)); }
      }} />
    </section>
  );
}

function NarrativeSourceManager({ token, onChanged }: { token: string; onChanged: () => void }) {
  const [handle, setHandle] = useState("");
  const [sources, setSources] = useState<JsonObject[]>([]);
  const [busy, setBusy] = useState(false);
  const [notice, setNotice] = useState("");
  const load = useCallback(async () => {
    try { setSources(toRows(await requestJson("/narratives/sources", token))); }
    catch (error) { setNotice(safeError(error)); }
  }, [token]);
  useEffect(() => { void load(); }, [load]);
  const add = async (event: FormEvent) => {
    event.preventDefault();
    const candidate = handle.trim().replace(/^@/, "");
    if (!candidate) return;
    setBusy(true); setNotice("");
    try {
      await requestJson("/narratives/sources", token, { method: "POST", body: JSON.stringify({ handle: candidate }) });
      setHandle("");
      setNotice("Bluesky resolved this handle. Resolution confirms routing, not source authority or post authenticity.");
      await load(); onChanged();
    } catch (error) { setNotice(safeError(error)); }
    finally { setBusy(false); }
  };
  const remove = async (did: string) => {
    try { await requestJson(`/narratives/sources/${encodeURIComponent(did)}`, token, { method: "DELETE" }); await load(); onChanged(); }
    catch (error) { setNotice(safeError(error)); }
  };
  return <section className="panel-card wallet-manager">
    <div className="panel-heading"><div><div className="panel-title">Tracked Bluesky sources</div><div className="panel-description">The live stream is filtered to accounts added here. Public handles only; no social sign-in token is requested.</div></div><RadioTower size={17} /></div>
    <form className="wallet-form" onSubmit={add}><label htmlFor="narrative-handle">Add a Bluesky handle</label><div className="input-action"><input id="narrative-handle" value={handle} onChange={(event) => setHandle(event.target.value)} placeholder="name.bsky.social or domain handle" maxLength={253} autoComplete="off" spellCheck={false} /><button className="button-primary" disabled={busy || handle.trim().length < 3}>{busy ? "Resolving…" : "Track source"}</button></div></form>
    <div className="research-callout amber-callout"><RadioTower size={15} /><div><b>Source resolution is not source verification.</b><span>Review the account’s official cross-links yourself. Claims and token associations remain unverified.</span></div></div>
    {notice ? <div className="notice-line" role="status">{notice}</div> : null}
    <div className="record-list">{sources.length ? sources.map((source) => <article className="record-card" key={String(source.did)}><div className="record-main"><div className="record-title">@{String(source.handle ?? "unknown")}</div><div className="record-meta"><span>{String(source.identity_state ?? "unknown")}</span><code>{String(source.did ?? "")}</code><span>{source.enabled === true || source.enabled === 1 ? "enabled" : "disabled"}</span></div></div><button className="remove-action" disabled={source.enabled === false || source.enabled === 0} onClick={() => void remove(String(source.did))}>Remove</button></article>) : <div className="empty-state">No social accounts are configured. The filtered live stream stays disconnected until a public handle is added.</div>}</div>
  </section>;
}

function NarrativeEdgeSummary({ data }: { data: PanelData | undefined }) {
  const edge = objectOf(data?.value);
  const providers = toRows(edge.detection_latency_by_provider);
  const attention = objectOf(edge.attention_dynamics);
  const themes = toRows(attention.themes);
  const hours = (value: unknown) => typeof value === "number" && Number.isFinite(value)
    ? value / 3600
    : null;
  return <section className="panel-card narrative-edge-summary" aria-label="Narrative evidence timing">
    <div className="panel-heading"><div><div className="panel-title">Narrative evidence and arrival delay</div><div className="panel-description">Observed source publication to local receipt; not a market execution latency.</div></div><RadioTower size={16} /></div>
    <div className="panel-body">
      {data?.status === "error" ? <div className="error-inline">{data.error ?? "Narrative evidence summary could not be loaded."}</div> : null}
      {(!data || data.status === "loading") && edge.event_count === undefined ? <div className="skeleton-stack"><div className="skeleton" /><div className="skeleton short" /></div> : null}
      {data?.status === "ready" ? <>
        <div className="summary-grid">
          <Metric title="All source events" value={edge.event_count} />
          <Metric title="Crypto-relevant" value={edge.market_relevant_events} />
          <Metric title="Fresh relevant" value={edge.fresh_market_relevant_events} />
          <Metric title="Token matches" value={edge.token_matches} />
          <Metric title="Unique mints" value={edge.unique_mints} />
        </div>
        {Number(edge.events_with_unclassified_legacy_relevance ?? 0) > 0 ? <p className="narrative-edge-note">{printable(edge.events_with_unclassified_legacy_relevance)} older events lack a persisted relevance annotation. Catalyst views recheck their text; all source events remain available for latency history.</p> : null}
        <div className="panel-heading narrative-attention-heading"><div><div className="panel-title">Configured-source attention</div><div className="panel-description">One-hour mention change, source concentration and repetition indicators.</div></div></div>
        {themes.length ? <div className="record-list">{themes.slice(0, 8).map((theme) => {
          const change = theme.attention_change_pct;
          const changeText = typeof change === "number" && Number.isFinite(change)
            ? `${change > 0 ? "+" : ""}${change.toFixed(1)}% vs prior hour`
            : String(theme.attention_change_state ?? "insufficient sample").replaceAll("_", " ");
          return <article className="record-card" key={String(theme.narrative_key)}>
            <div className="record-main">
              <div className="record-title">{String(theme.narrative_key ?? "Unclassified")}</div>
              <div className="record-meta">
                <span>{printable(theme.current_1h_mentions)} mentions / 1h</span>
                <span>{changeText}</span>
                <span>{printable(theme.unique_configured_sources_1h)} configured sources</span>
                <span>{theme.repeated_content_share_1h == null ? "repetition sample too small" : `repeated content ${(Number(theme.repeated_content_share_1h) * 100).toFixed(1)}%`}</span>
                <span>{printable(theme.unverified_mint_references_1h)} unverified mint references</span>
              </div>
            </div>
          </article>;
        })}</div> : <div className="empty-state">No recent configured-source narrative groups are available.</div>}
        <p className="narrative-edge-note">Only posts with a crypto/Solana anchor or valid mint mention enter narrative counts and catalyst matching. Unrelated configured-source posts remain stored for provenance and source-latency analysis. Attention metrics cover only configured public accounts; they are not network-wide trend or profit scores. Token references remain unverified.</p>
        {providers.length ? <div className="narrative-provider-list">{providers.map((provider) => <article className="narrative-provider-row" key={String(provider.provider)}>
          <div className="narrative-provider-title"><b>{String(provider.provider ?? "Unknown provider")}</b><span>{printable(provider.event_count)} events · {printable(provider.stale_event_count)} stale</span></div>
          <div className="summary-grid">
            <Metric title="Min delay" value={hours(provider.min_seconds)} suffix="h" />
            <Metric title="Median delay" value={hours(provider.median_seconds)} suffix="h" />
            <Metric title="Max delay" value={hours(provider.max_seconds)} suffix="h" />
          </div>
        </article>)}</div> : <div className="empty-state">No source publication-to-receipt timing samples are available yet.</div>}
        <p className="narrative-edge-note">Delay is measured from a provider publication timestamp to local receipt, using nonnegative observations. Stale feed entries remain visible in totals; stale content is excluded from fresh catalyst results. Marks do not establish executable returns or sellability.</p>
      </> : null}
    </div>
  </section>;
}

type StudioCondition = { feature: string; operator: "gte" | "lte"; threshold: number };

function StrategyStudioView({ token }: { token: string }) {
  const [statement, setStatement] = useState("");
  const [name, setName] = useState("");
  const [conditions, setConditions] = useState<StudioCondition[]>([
    { feature: "recent_unique_buyer_growth", operator: "gte", threshold: 3 },
  ]);
  const [historyHours, setHistoryHours] = useState(168);
  const [maxHoldingSeconds, setMaxHoldingSeconds] = useState(900);
  const [stopLoss, setStopLoss] = useState(0.25);
  const [takeProfit, setTakeProfit] = useState(0.5);
  const [liquidityDrop, setLiquidityDrop] = useState(0.4);
  const [features, setFeatures] = useState<JsonObject>({});
  const [hypotheses, setHypotheses] = useState<JsonObject[]>([]);
  const [experiments, setExperiments] = useState<JsonObject[]>([]);
  const [workers, setWorkers] = useState<JsonObject[]>([]);
  const [busy, setBusy] = useState("");
  const [notice, setNotice] = useState("");
  const [loadError, setLoadError] = useState("");

  const reload = useCallback(async () => {
    const responses = await Promise.allSettled([
      requestJson("/research/strategy-studio/features", token),
      requestJson("/research/strategy-studio/hypotheses?limit=100", token),
      requestJson("/research/strategy-studio/experiments?limit=50", token),
      requestJson("/research/agents", token),
    ]);
    const failures: string[] = [];
    if (responses[0].status === "fulfilled") setFeatures(objectOf(objectOf(responses[0].value).features));
    else failures.push("feature schema");
    if (responses[1].status === "fulfilled") setHypotheses(toRows(responses[1].value));
    else failures.push("hypotheses");
    if (responses[2].status === "fulfilled") setExperiments(toRows(responses[2].value));
    else failures.push("experiment history");
    if (responses[3].status === "fulfilled") setWorkers(toRows(objectOf(responses[3].value).workers));
    else failures.push("research workers");
    setLoadError(failures.length ? `Some Strategy Studio data could not load: ${failures.join(", ")}.` : "");
  }, [token]);

  useEffect(() => { void reload(); }, [reload]);

  const parse = async () => {
    setBusy("parse"); setNotice("");
    try {
      const parsed = objectOf(await requestJson("/research/strategy-studio/parse", token, {
        method: "POST", body: JSON.stringify({ statement }),
      }));
      const suggestions = Array.isArray(parsed.suggestions) ? parsed.suggestions as JsonObject[] : [];
      if (suggestions.length) {
        setConditions(suggestions.slice(0, 3).map((item) => ({
          feature: String(item.feature),
          operator: item.operator === "lte" ? "lte" : "gte",
          threshold: typeof item.threshold === "number" ? item.threshold : 0,
        })));
        setName(statement.trim().slice(0, 90));
      }
      const warnings = Array.isArray(parsed.warnings) ? parsed.warnings.map(String).join(" ") : "";
      setNotice(suggestions.length ? `Mapped to editable conditions. ${warnings}` : warnings || "No supported phrase template matched.");
    } catch (error) { setNotice(safeError(error)); }
    finally { setBusy(""); }
  };

  const register = async (event: FormEvent) => {
    event.preventDefault(); setBusy("register"); setNotice("");
    try {
      await requestJson("/research/strategy-studio/hypotheses", token, {
        method: "POST",
        body: JSON.stringify({
          name,
          statement,
          conditions,
          history_hours: historyHours,
          max_holding_seconds: maxHoldingSeconds,
          stop_loss_fraction: stopLoss,
          take_profit_fraction: takeProfit,
          trailing_stop_fraction: null,
          liquidity_drop_exit_fraction: liquidityDrop,
        }),
      });
      setNotice("Hypothesis pre-registered. Its definition is locked and the replay may run once.");
      await reload();
    } catch (error) { setNotice(safeError(error)); }
    finally { setBusy(""); }
  };

  const run = async (hypothesisId: string) => {
    if (!window.confirm("Run the one-time, capped historical replay for this pre-registered hypothesis? Results are hypothetical marks, not executable profits.")) return;
    setBusy(`run:${hypothesisId}`); setNotice("");
    try {
      const record = objectOf(await requestJson(`/research/strategy-studio/hypotheses/${encodeURIComponent(hypothesisId)}/run`, token, {
        method: "POST", body: "{}",
      }));
      setNotice(`Replay ${String(record.status)}. Historical marks are not executable trades.`);
      await reload();
    } catch (error) { setNotice(safeError(error)); await reload(); }
    finally { setBusy(""); }
  };

  const featureEntries = Object.entries(features).filter(([, value]) => !!value && typeof value === "object");
  const conditionErrors = conditions.length < 1 || conditions.length > 3 ? "Use one to three conditions." : "";
  return (
    <div className="studio-layout">
      <section className="studio-intro">
        <div><div className="eyebrow">RESTRICTED QUANT RESEARCH</div><h2>Turn a question into a testable hypothesis.</h2><p>Phrase templates suggest supported point-in-time features. You inspect and register the exact rules before a bounded, one-time replay.</p></div>
        <span className="paper-pill"><ShieldAlert size={14} /> PAPER RESEARCH ONLY</span>
      </section>
      <div className="studio-grid">
        <section className="panel-card studio-builder">
          <div className="panel-heading"><div><div className="panel-title">Hypothesis builder</div><div className="panel-description">No generated code, orders, or strict-risk-gate changes.</div></div><FlaskConical size={17} /></div>
          <label className="studio-label" htmlFor="studio-statement">Research question</label>
          <textarea id="studio-statement" maxLength={500} value={statement} onChange={(event) => setStatement(event.target.value)} placeholder="Investigate whether increasing independent buyer activity combined with liquidity growth predicts positive net returns." />
          <div className="studio-toolbar"><button className="button-quiet" disabled={busy !== "" || statement.trim().length < 4} onClick={() => void parse()}>{busy === "parse" ? "Mapping…" : "Suggest conditions"}</button><span>Restricted phrase templates · user review required</span></div>
          <form onSubmit={register}>
            <label className="studio-label" htmlFor="studio-name">Hypothesis name</label>
            <input id="studio-name" maxLength={100} value={name} onChange={(event) => setName(event.target.value)} placeholder="Name this experiment" />
            <div className="studio-section-head"><b>Entry conditions</b><button type="button" className="text-action" disabled={conditions.length >= 3} onClick={() => setConditions((items) => [...items, { feature: featureEntries[0]?.[0] ?? "recent_unique_buyer_growth", operator: "gte", threshold: 0 }])}>Add condition</button></div>
            <div className="studio-conditions">
              {conditions.map((condition, index) => {
                const meta = objectOf(features[condition.feature]);
                return <div className="studio-condition" key={`${index}-${condition.feature}`}>
                  <select aria-label={`Condition ${index + 1} feature`} value={condition.feature} onChange={(event) => setConditions((items) => items.map((item, itemIndex) => itemIndex === index ? { ...item, feature: event.target.value } : item))}>
                    {featureEntries.map(([key, value]) => <option key={key} value={key}>{String(objectOf(value).label ?? labelize(key))}</option>)}
                  </select>
                  <select aria-label={`Condition ${index + 1} operator`} value={condition.operator} onChange={(event) => setConditions((items) => items.map((item, itemIndex) => itemIndex === index ? { ...item, operator: event.target.value as "gte" | "lte" } : item))}><option value="gte">at least</option><option value="lte">at most</option></select>
                  <input aria-label={`Condition ${index + 1} threshold`} type="number" step="any" value={condition.threshold} onChange={(event) => setConditions((items) => items.map((item, itemIndex) => itemIndex === index ? { ...item, threshold: Number(event.target.value) } : item))} />
                  <span className="studio-unit">{String(meta.unit ?? "value")}</span>
                  <button type="button" className="remove-action" disabled={conditions.length <= 1} aria-label={`Remove condition ${index + 1}`} onClick={() => setConditions((items) => items.filter((_, itemIndex) => itemIndex !== index))}>Remove</button>
                  {meta.description ? <small>{String(meta.description)}</small> : null}
                </div>;
              })}
            </div>
            <div className="studio-config-grid">
              <label>History window (hours)<input type="number" min={24} max={2160} value={historyHours} onChange={(event) => setHistoryHours(Number(event.target.value))} /></label>
              <label>Maximum hold (seconds)<input type="number" min={60} max={86400} value={maxHoldingSeconds} onChange={(event) => setMaxHoldingSeconds(Number(event.target.value))} /></label>
              <label>Stop loss (fraction)<input type="number" min={0.01} max={1} step={0.01} value={stopLoss} onChange={(event) => setStopLoss(Number(event.target.value))} /></label>
              <label>Take profit (fraction)<input type="number" min={0.01} max={10} step={0.01} value={takeProfit} onChange={(event) => setTakeProfit(Number(event.target.value))} /></label>
              <label>Liquidity-drop exit<input type="number" min={0} max={1} step={0.01} value={liquidityDrop} onChange={(event) => setLiquidityDrop(Number(event.target.value))} /></label>
            </div>
            <button className="button-primary studio-register" type="submit" disabled={busy !== "" || !name.trim() || statement.trim().length < 10 || !!conditionErrors}>{busy === "register" ? "Registering…" : "Pre-register hypothesis"}</button>
            {conditionErrors ? <div className="notice-line">{conditionErrors}</div> : null}
          </form>
          {notice ? <div className="notice-line" role="status">{notice}</div> : null}
          {loadError ? <div className="error-inline"><FileWarning size={15} />{loadError}<button className="text-action" onClick={() => void reload()}>Retry</button></div> : null}
        </section>
        <section className="panel-card studio-workers">
          <div className="panel-heading"><div><div className="panel-title">Research workers</div><div className="panel-description">Deterministic diagnostics from persisted data; no simulated agent activity.</div></div><button className="icon-button" aria-label="Refresh research worker status" onClick={() => void reload()}><RefreshCw size={14} /></button></div>
          <div className="studio-worker-list">{workers.length ? workers.map((worker) => <article key={String(worker.id)}><div><b>{labelize(String(worker.id ?? "worker"))}</b><span>{labelize(String(worker.state ?? "unreported"))}</span></div><p>{String(worker.finding ?? worker.work ?? "No worker evidence returned.")}</p><details><summary>Evidence inspected</summary><pre>{JSON.stringify(redactObject(worker.evidence ?? {}), null, 2)}</pre></details></article>) : <div className="empty-state">Worker evidence is loading or unavailable.</div>}</div>
          <div className="studio-worker-note">Each worker reports its inputs and gaps. Model AUC, wallet counts and price marks alone do not establish an edge.</div>
        </section>
      </div>
      <section className="panel-card studio-history">
        <div className="panel-heading"><div><div className="panel-title">Registered hypotheses & replay results</div><div className="panel-description">Hypothesis definitions are locked at registration; each can be replayed once.</div></div><button className="icon-button" aria-label="Refresh Strategy Studio history" onClick={() => void reload()}><RefreshCw size={14} /></button></div>
        {hypotheses.length ? <div className="studio-hypotheses">{hypotheses.map((hypothesis) => {
          const hypothesisId = String(hypothesis.id ?? "");
          const runIds = Array.isArray(hypothesis.run_ids) ? hypothesis.run_ids.map(String) : [];
          const resultRecord = experiments.find((experiment) => String(experiment.id) === runIds[0]);
          const result = objectOf(resultRecord?.result);
          const oos = objectOf(result.out_of_sample);
          const random = objectOf(result.matched_random_baseline_out_of_sample);
          const conditionsView = Array.isArray(hypothesis.conditions) ? (hypothesis.conditions as JsonObject[]) : [];
          return <article className="studio-hypothesis" key={hypothesisId}>
            <div className="studio-hypothesis-head"><div><b>{String(hypothesis.name ?? "Untitled")}</b><p>{String(hypothesis.statement ?? "")}</p></div><span className="state-tag">{String(hypothesis.status ?? "unknown")}</span></div>
            <div className="studio-rule-list">{conditionsView.map((condition, index) => <span key={`${index}-${String(condition.feature)}`}>{String(condition.feature)} {condition.operator === "lte" ? "≤" : "≥"} {printable(condition.threshold)}</span>)}</div>
            <div className="studio-hypothesis-foot"><span>Pre-registered {String(hypothesis.pre_registered_at ?? "time unavailable")}</span><span>{printable(result.source_observations)} observations</span>{hypothesis.status === "registered" ? <button className="button-primary small" disabled={busy !== ""} onClick={() => void run(hypothesisId)}>{busy === `run:${hypothesisId}` ? "Running…" : "Run one-time replay"}</button> : null}</div>
            {resultRecord ? <div className="studio-result">
              {resultRecord.status === "completed" ? <>
                <div className="summary-grid"><Metric title="OOS closed mark trades" value={oos.closed_mark_trades} /><Metric title="OOS net expectancy" value={oos.net_expectancy_sol_per_closed_mark_trade} suffix="SOL / mark trade" /><Metric title="OOS win rate" value={oos.win_rate} /><Metric title="Matched random OOS trades" value={random.closed_mark_trades} /><Metric title="Random OOS expectancy" value={random.net_expectancy_sol_per_closed_mark_trade} suffix="SOL / mark trade" /><Metric title="Modeled fees" value={oos.fees_and_network_cost_sol} suffix="SOL" /></div>
                {Number(result.source_observations ?? 0) === 0 ? <div className="error-inline">No observations fell within this registered history window. No performance result is available.</div> : null}
                <div className="studio-result-warning">Hypothetical constant-product marks only. No sellability proof or executable profit. Entry conditions are descriptive; this page cannot write paper orders.</div>
              </> : <div className="error-inline">{String(resultRecord.failure ?? "Replay state: " + String(resultRecord.status))}</div>}
            </div> : null}
          </article>;
        })}</div> : <div className="empty-state">No hypotheses are registered yet. A registration is stored before any replay begins.</div>}
      </section>
      <section className="panel-card studio-history">
        <div className="panel-heading"><div><div className="panel-title">Experiment ledger</div><div className="panel-description">Append-only run records retained separately from strict paper orders and portfolio results.</div></div></div>
        {experiments.length ? <DataRows rows={experiments.map((experiment) => ({ id: experiment.id, hypothesis_id: experiment.hypothesis_id, status: experiment.status, started_at: experiment.started_at, finished_at: experiment.finished_at }))} /> : <div className="empty-state">No replay has been run.</div>}
      </section>
    </div>
  );
}

function ProviderSetup({ token, setup, onSaved }: { token: string; setup?: PanelData; onSaved: () => void }) {
  const [busy, setBusy] = useState(false);
  const [feedback, setFeedback] = useState("");
  const [failed, setFailed] = useState(false);
  const summary = objectOf(setup?.value);
  const configured = objectOf(summary.credentials).helius_api_key_configured;
  const overridden = Array.isArray(summary.environment_overrides) && summary.environment_overrides.includes("HELIUS_API_KEY");

  async function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const form = event.currentTarget;
    const value = new FormData(form).get("helius");
    if (typeof value !== "string" || !value.trim() || busy || overridden) return;
    const body = JSON.stringify({ helius_api_key: value.trim() });
    form.reset();
    setBusy(true);
    setFeedback("");
    setFailed(false);
    try {
      const result = objectOf(await requestJson("/configuration/setup", token, { method: "POST", body }));
      if (result.saved !== true) throw new Error("HAISE did not confirm the save.");
      setFeedback("Helius key saved locally. It will take effect after a graceful restart.");
      onSaved();
    } catch (error) {
      setFailed(true);
      setFeedback(safeError(error));
    } finally {
      setBusy(false);
    }
  }

  return <section className="panel-card studio-builder provider-setup">
    <div className="panel-heading"><div><div className="panel-title">Provider setup</div>
      <div className="panel-description">Helius RPC · Local credential storage</div></div><LockKeyhole size={17} /></div>
    <form onSubmit={save} autoComplete="off">
      <label className="studio-label" htmlFor="provider-helius-key">Helius API key</label>
      <input id="provider-helius-key" type="password" name="helius" autoComplete="off" spellCheck={false}
        autoCapitalize="none" placeholder="Enter a replacement key" maxLength={256} required disabled={busy || overridden} />
      <div className="studio-toolbar"><button type="submit" className="button-primary" disabled={busy || overridden}>
        {busy ? "Saving…" : "Save Helius key"}</button>
        <span>{configured === true ? "Currently loaded" : configured === false ? "Not loaded" : "Loading status"}</span></div>
    </form>
    {overridden ? <div className="error-inline" role="alert">An environment override controls the Helius key. Clear it before saving here.</div> : null}
    {feedback ? <div className={failed ? "error-inline" : "notice-line"} role={failed ? "alert" : "status"}>{feedback}</div> : null}
  </section>;
}

function App() {
  const [token, setToken] = useState(() => sessionStorage.getItem("haise-control-token") ?? "");
  const [tokenDraft, setTokenDraft] = useState("");
  const [authError, setAuthError] = useState("");
  const [page, setPage] = useState<PageId>("overview");
  const [collapsed, setCollapsed] = useState(false);
  const [mode, setMode] = useState("forward_live");
  const [refreshVersion, setRefreshVersion] = useState(0);
  const [panels, setPanels] = useState<Record<string, PanelData>>({});
  const [actionBusy, setActionBusy] = useState("");
  const [toast, setToast] = useState("");
  const [selectedMint, setSelectedMint] = useState("");
  const [query, setQuery] = useState("");
  const [lastRefresh, setLastRefresh] = useState<number | null>(null);

  const specs = useMemo(() => specsFor(page, mode), [page, mode]);
  const requestSpecs = useMemo(() => [
    ...specs,
    ...HEADER_PANELS.filter((headerPanel) => !specs.some((panel) => panel.id === headerPanel.id)),
  ], [specs]);
  const refreshAll = useCallback(() => setRefreshVersion((value) => value + 1), []);

  useEffect(() => {
    if (!token) return;
    const controllers = new Map<string, AbortController>();
    for (const spec of requestSpecs) {
      const controller = new AbortController();
      controllers.set(spec.id, controller);
      setPanels((current) => ({ ...current, [spec.id]: { status: "loading", value: current[spec.id]?.value } }));
      requestJson(spec.path, token, { signal: controller.signal })
        .then((value) => {
          setPanels((current) => ({ ...current, [spec.id]: { status: "ready", value: redactObject(value), loadedAt: Date.now() } }));
          if (spec.id === "status" || spec.id === "portfolio") setLastRefresh(Date.now());
        })
        .catch((error) => {
          if (controller.signal.aborted) return;
          const message = safeError(error);
          setPanels((current) => ({ ...current, [spec.id]: { status: "error", error: message, value: current[spec.id]?.value } }));
          if (/HTTP 401/.test(message)) {
            sessionStorage.removeItem("haise-control-token");
            setToken("");
            setAuthError("The current session token was rejected. Re-enter the API control token.");
          }
        });
    }
    return () => controllers.forEach((controller) => controller.abort());
  }, [token, requestSpecs, refreshVersion]);

  useEffect(() => {
    const timer = window.setInterval(() => {
      if (!document.hidden && token) setRefreshVersion((value) => value + 1);
    }, 30_000);
    return () => window.clearInterval(timer);
  }, [token]);

  useEffect(() => {
    if (!toast) return;
    const timer = window.setTimeout(() => setToast(""), 3_600);
    return () => window.clearTimeout(timer);
  }, [toast]);

  const connect = async (event: FormEvent) => {
    event.preventDefault();
    const candidate = tokenDraft.trim();
    if (!candidate) { setAuthError("Enter the API control token to connect to the local service."); return; }
    setAuthError("");
    try {
      await requestJson("/portfolio", candidate);
      sessionStorage.setItem("haise-control-token", candidate);
      setToken(candidate);
      setTokenDraft("");
      setToast("Authenticated local API session established.");
    } catch (error) {
      setAuthError(safeError(error));
    }
  };

  const logout = () => {
    sessionStorage.removeItem("haise-control-token");
    setToken(""); setTokenDraft(""); setPanels({}); setAuthError("");
  };

  const control = async (name: "pause" | "resume" | "kill") => {
    if (name === "kill" && !window.confirm("Activate the paper evaluation emergency stop? This pauses new simulated entries. It does not submit or broadcast transactions.")) return;
    setActionBusy(name);
    try {
      const result = objectOf(await requestJson(`/control/${name}`, token, { method: "POST", body: "{}" }));
      setToast(name === "kill" ? "Emergency stop is active. New paper entries are paused." : name === "pause" ? "Paper evaluation paused." : "Paper evaluation resumed by the API.");
      if (result.killed || name !== "resume") setPanels((current) => ({ ...current, status: { status: "loading", value: current.status?.value } }));
      refreshAll();
    } catch (error) { setToast(safeError(error)); }
    finally { setActionBusy(""); }
  };

  const specsNow = specs;
  const status = objectOf(panels.status?.value);
  const crawler = objectOf(status.crawler);
  const providerRows = toRows(panels.providers?.value);
  const unhealthyProviders = providerRows.filter((provider) =>
    provider.configured === true && provider.healthy === false && provider.health_state !== "awaiting_persisted_event",
  ).length;
  const pendingProviders = providerRows.filter((provider) =>
    provider.configured === true && (provider.healthy == null || provider.health_state === "awaiting_persisted_event"),
  ).length;
  const scannerState = String(status.crawler_state ?? (status.crawler_connected === true ? "connected" : status.crawler_connected === false ? "reconnecting" : crawler.status ?? "Status not reported"));
  const fallback = objectOf(objectOf(status.crawler_diagnostics).solana_rpc_discovery);
  const lastFallback = typeof fallback.last_persisted_at === "string" ? Date.parse(fallback.last_persisted_at) : NaN;
  const fallbackActive = scannerState === "solana_rpc_fallback_discovering" || (
    fallback.enabled === true && Number.isFinite(lastFallback) && Date.now() - lastFallback < 120_000 && Date.now() - lastFallback >= -5_000
  );
  const scannerText = fallbackActive ? "Discovering via Solana RPC" : scannerState;
  const selectedPage = MENU.find((item) => item.id === page);
  const filterText = query.toLowerCase();

  if (!token) {
    return (
      <main className="auth-screen">
        <div className="auth-orb orb-one" /><div className="auth-orb orb-two" />
        <form className="auth-card" onSubmit={connect}>
          <div className="brand-mark"><span className="brand-glyph"><Activity size={23} /></span><span>HAISE <b>AI HUNTER PRO</b></span></div>
          <div className="eyebrow">LOCAL RESEARCH TERMINAL</div>
          <h1>Connect to your<br /><span>paper trading lab.</span></h1>
          <p>Authenticated, localhost-only market research. Real-money execution is disabled.</p>
          <label className="auth-label" htmlFor="control-token">API control token</label>
          <div className="auth-input"><LockKeyhole size={16} /><input id="control-token" type="password" autoComplete="current-password" value={tokenDraft} onChange={(event) => setTokenDraft(event.target.value)} placeholder="Enter local control token" /></div>
          <button className="button-primary auth-connect" type="submit">Authenticate <ChevronRight size={16} /></button>
          {authError ? <div className="auth-error" role="alert">{authError}</div> : null}
          <div className="auth-safety"><ShieldCheck size={15} /> Token remains in this browser tab only. Never enter a wallet seed phrase.</div>
          <div className="auth-footer"><span><span className="status-dot neutral" /> Local API</span><span>PAPER ONLY</span></div>
        </form>
      </main>
    );
  }

  const pageSpecs = specsNow.filter((spec) => {
    if (page === "wallets" && spec.id === "wallets") return false;
    if (!filterText) return true;
    const panel = panels[spec.id];
    const serialized = JSON.stringify(redactObject(panel?.value ?? "")).toLowerCase();
    return spec.title.toLowerCase().includes(filterText) || serialized.includes(filterText);
  });

  return (
    <div className={`app-shell ${collapsed ? "sidebar-collapsed" : ""}`}>
      <aside className="sidebar">
        <div className="brand-row"><span className="brand-glyph"><Activity size={20} /></span>{!collapsed ? <div className="brand-name">HAISE <b>AI HUNTER PRO</b><small>MARKET RESEARCH</small></div> : null}</div>
        <button className="collapse-button" title={collapsed ? "Expand navigation" : "Collapse navigation"} onClick={() => setCollapsed((value) => !value)}>{collapsed ? <ChevronRight size={15} /> : <ChevronLeft size={15} />}</button>
        <nav className="side-nav" aria-label="Main navigation">
          {MENU.map((item, index) => {
            const Icon = item.icon;
            const previous = MENU[index - 1];
            return <Fragment key={item.id}>
              {item.group && !collapsed ? <div className="nav-group">{item.group}</div> : null}
              {item.group && collapsed && previous?.group !== item.group ? <div className="nav-separator" /> : null}
              <button className={`nav-item ${page === item.id ? "active" : ""}`} onClick={() => { setPage(item.id); setQuery(""); setCollapsed(false); }} title={collapsed ? item.label : undefined} aria-current={page === item.id ? "page" : undefined}>
                <Icon size={17} strokeWidth={1.8} /><span>{item.label}</span>{page === item.id ? <span className="nav-active-line" /> : null}
              </button>
            </Fragment>;
          })}
        </nav>
        <div className="sidebar-bottom">
          <div className="safety-card"><ShieldCheck size={17} /><div><b>PAPER ONLY</b><span>Live execution disabled</span></div></div>
          <button className="nav-item logout-item" onClick={logout} title={collapsed ? "Disconnect" : undefined}><LogOut size={16} /><span>Disconnect session</span></button>
          {!collapsed ? <div className="version-note">HAISE AI HUNTER PRO<br />Read-only intelligence · 2026</div> : null}
        </div>
      </aside>

      <main className="main-area">
        <header className="topbar">
          <div className="topbar-left"><button className="mobile-menu" onClick={() => setCollapsed((value) => !value)} aria-label="Toggle navigation"><Menu size={18} /></button><div className="breadcrumb">Terminal <ChevronRight size={13} /> <b>{selectedPage?.label ?? "Overview"}</b></div></div>
          <div className="topbar-right">
            <div className="scanner-status"><span className={`status-dot ${fallbackActive || status.crawler_ready === true ? "live" : "neutral"}`} /><span>Scanner <b>{scannerText}</b></span></div>
            <div className={`provider-pill ${unhealthyProviders ? "warn" : ""}`}><span className={`status-dot ${unhealthyProviders ? "bad" : pendingProviders || !providerRows.length ? "neutral" : "live"}`} /><span>{providerRows.length ? `${unhealthyProviders ? `${unhealthyProviders} failing · ${pendingProviders} pending/stale` : pendingProviders ? `${pendingProviders} pending/stale` : "Providers connected"}` : "Provider status loading"}</span></div>
            <button className="header-refresh" onClick={refreshAll} title="Refresh current page panels"><RefreshCw size={15} /><span>Refresh</span></button>
            <button className="emergency-button" disabled={actionBusy === "kill"} onClick={() => control("kill")}><AlertOctagon size={15} /><span>{actionBusy === "kill" ? "Stopping…" : "Emergency stop"}</span></button>
          </div>
        </header>

        <div className="page-content">
          <div className="page-heading">
            <div><div className="eyebrow">HAISE AI HUNTER PRO <span className="eyebrow-separator">/</span> {selectedPage?.group ?? "RESEARCH"}</div><h1>{selectedPage?.label}</h1><p>Live observations and persisted evidence. Unknown fields remain unknown.</p></div>
            <div className="page-actions">
              <label className="search-field"><Search size={14} /><input aria-label="Filter current view" value={query} onChange={(event) => setQuery(event.target.value)} placeholder="Filter current view" /></label>
              {page === "research" ? <label className="select-field"><span>Mode</span><select value={mode} onChange={(event) => setMode(event.target.value)}><option value="forward_live">Forward live</option><option value="historical_replay">Historical replay</option></select><ChevronDown size={12} /></label> : null}
            </div>
          </div>

          <div className="paper-banner"><span className="paper-pill"><ShieldAlert size={14} /> PAPER ONLY</span><span>Simulated research only. Live trading, signing and transaction broadcasting are disabled.</span><span className="banner-updated">{lastRefresh ? `Synced ${new Date(lastRefresh).toLocaleTimeString()}` : "Connecting panels"}</span></div>

          {page === "overview" ? <>
            <div className="overview-grid">
              <section className="hero-card">
                <div className="hero-top"><div><div className="eyebrow">STRICT PAPER ACCOUNT</div><div className="hero-title">Portfolio overview</div></div><span className="live-tag"><span className="status-dot neutral" /> Ledger connected</span></div>
                <div className="hero-metrics">{MAIN_METRICS.slice(0, 4).map(([title, keys, suffix]) => <Metric key={title} title={title} value={firstNumeric(objectOf(panels.portfolio?.value), keys)} suffix={suffix} />)}</div>
                <div className="hero-chart-head"><span>Persisted paper performance</span><span>Source timestamps only</span></div>
                <PerformanceChart value={panels.history?.value} />
              </section>
              <section className="status-stack">
                <div className="status-card"><div className="status-card-head"><span className="icon-tile violet"><Gauge size={17} /></span><span className="card-kicker">CRAWLER</span></div><div className="status-card-value">{scannerText}</div><div className="status-card-foot">{fallbackActive ? "The fallback is persisting confirmed launches and migrations." : "Discovery health follows persisted events."}</div></div>
                <div className="status-card"><div className="status-card-head"><span className="icon-tile green"><Database size={17} /></span><span className="card-kicker">RESEARCH</span></div><div className="status-card-value">{printable(objectOf(panels.summary?.value).candidate_count ?? objectOf(panels.summary?.value).evaluated_count)}</div><div className="status-card-foot">Candidate totals returned by the research API.</div></div>
                <div className="status-card"><div className="status-card-head"><span className="icon-tile amber"><Bell size={17} /></span><span className="card-kicker">MODEL STATUS</span></div><div className="status-card-value">{String(objectOf(objectOf(panels.ml?.value).serving).status ?? "Not reported")}</div><div className="status-card-foot">Models remain research-only unless independently validated.</div></div>
                <div className="control-card"><div><span className="card-kicker">PAPER EVALUATION</span><span className="control-sub">Pause, resume, or stop new simulated entries.</span></div><div className="control-buttons"><button className="button-quiet" disabled={!!actionBusy} onClick={() => control("pause")}>{actionBusy === "pause" ? "Pausing…" : "Pause"}</button><button className="button-primary small" disabled={!!actionBusy} onClick={() => control("resume")}>{actionBusy === "resume" ? "Resuming…" : "Resume"}</button></div></div>
              </section>
            </div>
            <div className="section-label"><div><h2>Live intelligence</h2><p>Each panel loads independently; a slow provider does not blank the page.</p></div><span className="subtle-count">{specsNow.length} panels</span></div>
          </> : null}

          {page === "research" ? <div className="research-callout"><Sparkles size={16} /><div><b>Research marks are hypothetical.</b><span>Shadow outcomes are not executable fills. Strict paper entries continue to require all mandatory evidence and risk gates.</span></div></div> : null}
          {page === "narratives" ? <div className="research-callout amber-callout"><RadioTower size={16} /><div><b>Research only. No trade recommendations or orders.</b><span>Bluesky firehose access is scoped to configured public accounts. Social text, repost context, image meaning, engagement counts and token authenticity can be incomplete or unavailable.</span></div></div> : null}
          {page === "narratives" ? <NarrativeEdgeSummary data={panels["narrative-edge"]} /> : null}
          {page === "studio" ? <StrategyStudioView token={token} /> : null}
          {page === "settings" ? <ProviderSetup token={token} setup={panels.setup} onSaved={refreshAll} /> : null}
          {page === "portfolio" ? <div className="research-callout amber-callout"><Coins size={16} /><div><b>Two paper modes are kept distinct.</b><span>Strict paper is risk-gated; experimental strategy portfolios are hypothetical shadow accounts. No live balances are connected.</span></div></div> : null}

          {page === "wallets" ? <WalletManager data={panels.wallets} token={token} onChanged={refreshAll} /> : null}
          {page === "narratives" ? <NarrativeSourceManager token={token} onChanged={refreshAll} /> : null}

          {page !== "studio" ? <div className={`panel-grid ${page === "overview" ? "overview-panels" : ""}`}>
            {pageSpecs.map((spec) => <ApiPanel key={`${spec.id}-${spec.path}`} spec={spec} data={panels[spec.id]} onRefresh={refreshAll} onOpenToken={setSelectedMint} onRemoveWallet={page === "wallets" ? async (address) => {
              try { await requestJson(`/wallets/${encodeURIComponent(address)}`, token, { method: "DELETE" }); setToast("Public wallet removed from active monitoring."); refreshAll(); }
              catch (error) { setToast(safeError(error)); }
            } : undefined} />)}
          </div> : null}
          {!pageSpecs.length && page !== "studio" ? <div className="empty-state page-empty">No current panel matches “{query}”.</div> : null}

          <footer className="page-footer"><span>HAISE AI HUNTER PRO</span><span><CircleHelp size={13} /> Scores summarize observed evidence; they are not profit probabilities.</span><span>LIVE_TRADING_ENABLED=false</span></footer>
        </div>
      </main>

      {selectedMint ? <TokenModal mint={selectedMint} token={token} onClose={() => setSelectedMint("")} /> : null}
      <AnimatePresence>{toast ? <motion.div className="toast" role="status" initial={{ opacity: 0, y: 10 }} animate={{ opacity: 1, y: 0 }} exit={{ opacity: 0, y: 8 }}>{toast}<button onClick={() => setToast("")} aria-label="Dismiss notification"><X size={14} /></button></motion.div> : null}</AnimatePresence>
    </div>
  );
}

export default App;
