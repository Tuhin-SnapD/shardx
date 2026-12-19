"use client";

import { FormEvent, useCallback, useEffect, useState } from "react";

type IndexStats = { documents: number; terms: number; generation: number };
type Replica = {
  id: string;
  address: string;
  grpc_address?: string;
  role?: string;
  healthy: boolean;
  sequence: number;
  lag: number;
  stats: IndexStats;
  error?: string;
};
type Shard = {
  id: number;
  stats: IndexStats;
  replicas?: Replica[];
  primary_address?: string;
  primary_healthy: boolean;
  primary_error?: string;
  promotion_ready: boolean;
  promotion_reason?: string;
};
type Coordination = {
  mode: string;
  node_id?: string;
  state: string;
  leader_id?: string;
  term: number;
  lease_ttl_seconds?: number;
  members?: { id: string; address?: string }[];
};
type Document = { id: string; title: string; content: string };
type Hit = { document: Document; score: number };
type Operation = { label: string; id: string; time: string; kind: "index" | "delete" };
type DashboardSection = "overview" | "search" | "topology" | "pipeline" | "activity";
const dashboardSections: DashboardSection[] = [
  "overview",
  "search",
  "topology",
  "pipeline",
  "activity",
];

const emptyStats: IndexStats = { documents: 0, terms: 0, generation: 0 };
const searchPageSize = 3;
const format = (value: number) => new Intl.NumberFormat().format(value || 0);

function Icon({ name, size = 17 }: { name: string; size?: number }) {
  const common = {
    width: size,
    height: size,
    viewBox: "0 0 24 24",
    fill: "none",
    stroke: "currentColor",
    strokeWidth: 1.7,
    strokeLinecap: "round" as const,
    strokeLinejoin: "round" as const,
    "aria-hidden": true as const,
  };
  const paths: Record<string, React.ReactNode> = {
    grid: (
      <>
        <rect x="3" y="3" width="7" height="7" rx="1.5" />
        <rect x="14" y="3" width="7" height="5" rx="1.5" />
        <rect x="14" y="12" width="7" height="9" rx="1.5" />
        <rect x="3" y="14" width="7" height="7" rx="1.5" />
      </>
    ),
    search: (
      <>
        <circle cx="10.8" cy="10.8" r="6.8" />
        <path d="m16 16 4.8 4.8" />
      </>
    ),
    nodes: (
      <>
        <rect x="8" y="2.5" width="8" height="6" rx="1.5" />
        <rect x="2.5" y="15.5" width="8" height="6" rx="1.5" />
        <rect x="13.5" y="15.5" width="8" height="6" rx="1.5" />
        <path d="M12 8.5v3.2M6.5 15.5v-3.8h11v3.8" />
      </>
    ),
    flow: (
      <>
        <path d="M4 5h16M4 12h10M4 19h6" />
        <circle cx="18" cy="12" r="2" />
        <circle cx="14" cy="19" r="2" />
      </>
    ),
    file: (
      <>
        <path d="M13.5 3H6a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V9.5Z" />
        <path d="M13 3v7h7M8 14h8M8 17h8" />
      </>
    ),
    plus: (
      <>
        <path d="M12 5v14M5 12h14" />
      </>
    ),
    refresh: (
      <>
        <path d="M20 7v5h-5M4 17v-5h5" />
        <path d="M5.5 9a7 7 0 0 1 11.8-2L20 12M4 12l2.7 5a7 7 0 0 0 11.8-2" />
      </>
    ),
    arrow: (
      <>
        <path d="M5 12h14M13 6l6 6-6 6" />
      </>
    ),
    box: (
      <>
        <path d="m12 3 9 5-9 5-9-5 9-5Z" />
        <path d="m3 8 9 5 9-5M3 8v9l9 5 9-5V8M12 13v9" />
      </>
    ),
    activity: (
      <>
        <path d="M3 12h4l3-8 4 16 3-8h4" />
      </>
    ),
    clock: (
      <>
        <circle cx="12" cy="12" r="9" />
        <path d="M12 7v5l3 2" />
      </>
    ),
    check: (
      <>
        <path d="m5 12 4 4L19 6" />
      </>
    ),
    close: (
      <>
        <path d="m18 6-12 12M6 6l12 12" />
      </>
    ),
    github: (
      <>
        <path d="M9 19c-4.3 1.4-4.3-2.5-6-3m12 6v-3.9a3.4 3.4 0 0 0-.9-2.7c3-.3 6.1-1.5 6.1-6.8a5.3 5.3 0 0 0-1.4-3.7 4.9 4.9 0 0 0-.1-3.7s-1.2-.4-3.9 1.4a13.4 13.4 0 0 0-7.1 0C5 1.9 3.8 2.3 3.8 2.3a4.9 4.9 0 0 0-.1 3.7 5.3 5.3 0 0 0-1.4 3.7c0 5.3 3.1 6.5 6.1 6.8a3.4 3.4 0 0 0-.9 2.7V22" />
      </>
    ),
  };
  return <svg {...common}>{paths[name] || paths.box}</svg>;
}

async function api<T>(url: string, init?: RequestInit): Promise<T> {
  const response = await fetch(url, {
    ...init,
    cache: "no-store",
    headers: { ...(init?.body ? { "Content-Type": "application/json" } : {}), ...init?.headers },
  });
  if (!response.ok) {
    let message = `Request failed (${response.status})`;
    try {
      message = (await response.json()).error || message;
    } catch {
      /* keep status text */
    }
    throw new Error(message);
  }
  if (response.status === 204) return undefined as T;
  return response.json() as Promise<T>;
}

export default function Dashboard() {
  const [activeSection, setActiveSection] = useState<DashboardSection>("overview");
  const [stats, setStats] = useState<IndexStats>(emptyStats);
  const [shards, setShards] = useState<Shard[]>([]);
  const [coordination, setCoordination] = useState<Coordination>({
    mode: "standalone",
    state: "active",
    term: 0,
  });
  const [connected, setConnected] = useState(false);
  const [healthStatus, setHealthStatus] = useState("unknown");
  const [loading, setLoading] = useState(true);
  const [query, setQuery] = useState("");
  const [searchedQuery, setSearchedQuery] = useState("");
  const [hits, setHits] = useState<Hit[]>([]);
  const [currentPage, setCurrentPage] = useState(1);
  const [searching, setSearching] = useState(false);
  const [error, setError] = useState("");
  const [dialogOpen, setDialogOpen] = useState(false);
  const [saving, setSaving] = useState(false);
  const [promotingShard, setPromotingShard] = useState<number | null>(null);
  const [doc, setDoc] = useState({ id: "", title: "", content: "" });
  const [operations, setOperations] = useState<Operation[]>([]);
  const [toast, setToast] = useState("");

  const refresh = useCallback(async () => {
    try {
      const [health, cluster] = await Promise.all([
        api<{ status: string; index: IndexStats }>("/api/health"),
        api<{ shards: Shard[]; coordination?: Coordination }>("/api/cluster"),
      ]);
      setStats(health.index || emptyStats);
      setHealthStatus(health.status || "unknown");
      setShards(cluster.shards || []);
      setCoordination(cluster.coordination || { mode: "standalone", state: "active", term: 0 });
      setConnected(true);
      setError("");
    } catch (reason) {
      setConnected(false);
      setHealthStatus("offline");
      setError(reason instanceof Error ? reason.message : "Cluster endpoint unavailable");
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void refresh();
    const timer = window.setInterval(() => void refresh(), 15000);
    return () => window.clearInterval(timer);
  }, [refresh]);

  useEffect(() => {
    const syncSection = () => {
      const section = window.location.hash.slice(1) as DashboardSection;
      setActiveSection(dashboardSections.includes(section) ? section : "overview");
    };
    syncSection();
    window.addEventListener("hashchange", syncSection);
    return () => window.removeEventListener("hashchange", syncSection);
  }, []);

  useEffect(() => {
    if (!toast) return;
    const timer = window.setTimeout(() => setToast(""), 3000);
    return () => window.clearTimeout(timer);
  }, [toast]);

  async function runSearch(event?: FormEvent, value = query) {
    event?.preventDefault();
    const term = value.trim();
    if (!term || searching) return;
    setSearching(true);
    setError("");
    setSearchedQuery(term);
    setCurrentPage(1);
    try {
      const result = await api<{ hits: Hit[] }>(
        `/api/search?q=${encodeURIComponent(term)}&limit=100`,
      );
      setHits(result.hits || []);
    } catch (reason) {
      setHits([]);
      setError(reason instanceof Error ? reason.message : "Search failed");
    } finally {
      setSearching(false);
      void refresh();
    }
  }

  async function saveDocument(event: FormEvent) {
    event.preventDefault();
    if (saving) return;
    setSaving(true);
    try {
      await api<void>(`/api/documents/${encodeURIComponent(doc.id.trim())}`, {
        method: "PUT",
        body: JSON.stringify({ title: doc.title, content: doc.content }),
      });
      setOperations((items) =>
        [
          {
            label: "Document indexed",
            id: doc.id.trim(),
            time: new Date().toLocaleTimeString(),
            kind: "index" as const,
          },
          ...items,
        ].slice(0, 5),
      );
      setToast(`Indexed “${doc.id.trim()}”`);
      setDoc({ id: "", title: "", content: "" });
      setDialogOpen(false);
      void refresh();
      if (searchedQuery) void runSearch(undefined, searchedQuery);
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Index request failed");
    } finally {
      setSaving(false);
    }
  }

  async function deleteDocument(id: string) {
    if (!window.confirm(`Delete “${id}” from the index?`)) return;
    try {
      await api<void>(`/api/documents/${encodeURIComponent(id)}`, { method: "DELETE" });
      setOperations((items) =>
        [
          {
            label: "Document deleted",
            id,
            time: new Date().toLocaleTimeString(),
            kind: "delete" as const,
          },
          ...items,
        ].slice(0, 5),
      );
      setToast(`Deleted “${id}”`);
      if (searchedQuery) void runSearch(undefined, searchedQuery);
      void refresh();
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Delete request failed");
    }
  }

  async function promoteReplica(shard: Shard) {
    if (!shard.promotion_ready || promotingShard !== null) return;
    if (
      !window.confirm(
        `Promote the fully synced replica for shard ${shard.id}? The current primary will become its replica.`,
      )
    )
      return;
    setPromotingShard(shard.id);
    setError("");
    try {
      await api(`/api/cluster`, { method: "POST", body: JSON.stringify({ shard_id: shard.id }) });
      setToast(`Shard ${shard.id} primary handoff complete`);
      await refresh();
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Replica handoff failed");
    } finally {
      setPromotingShard(null);
    }
  }

  const totalDocuments = shards.reduce(
    (sum, shard) => sum + Number(shard.stats?.documents || 0),
    0,
  );
  const replicas = shards.flatMap((shard) => shard.replicas || []);
  const syncedReplicas = replicas.filter((replica) => replica.healthy).length;
  const topScore = Math.max(0.0001, ...hits.map((hit) => Number(hit.score) || 0));
  const pageCount = Math.max(1, Math.ceil(hits.length / searchPageSize));
  const pageHits = hits.slice((currentPage - 1) * searchPageSize, currentPage * searchPageSize);
  const firstVisibleHit = hits.length ? (currentPage - 1) * searchPageSize + 1 : 0;
  const lastVisibleHit = Math.min(currentPage * searchPageSize, hits.length);

  return (
    <div className="app-shell">
      <aside className="sidebar">
        <a className="brand" href="#overview" aria-label="ShardX home">
          <span className="brand-symbol">
            <svg viewBox="0 0 36 36" fill="none" aria-hidden="true">
              <path
                d="m18 2.8 15 8.7v13L18 33.2 3 24.5v-13l15-8.7Z"
                stroke="currentColor"
                strokeWidth="1.4"
              />
              <path
                d="M18 2.8v15.3m15-6.6-15 6.6-15-6.6M18 18.1v15.1m0-15.1 15 6.4M18 18.1 3 24.5"
                stroke="currentColor"
                strokeWidth="1.2"
              />
              <circle cx="18" cy="18" r="2.5" fill="currentColor" />
            </svg>
          </span>
          <span>
            <strong>
              Shard<span>X</span>
            </strong>
            <small>DISTRIBUTED SEARCH</small>
          </span>
        </a>
        <div className="sidebar-label">OPERATIONS</div>
        <nav className="side-nav" aria-label="Dashboard navigation">
          <a
            className={`nav-link ${activeSection === "overview" ? "selected" : ""}`}
            href="#overview"
          >
            <Icon name="grid" />
            Overview
          </a>
          <a className={`nav-link ${activeSection === "search" ? "selected" : ""}`} href="#search">
            <Icon name="search" />
            Search lab
          </a>
          <a
            className={`nav-link ${activeSection === "topology" ? "selected" : ""}`}
            href="#topology"
          >
            <Icon name="nodes" />
            Shard topology<span className="nav-value">{shards.length || "—"}</span>
          </a>
          <a
            className={`nav-link ${activeSection === "pipeline" ? "selected" : ""}`}
            href="#pipeline"
          >
            <Icon name="flow" />
            Query pipeline
          </a>
          <a
            className={`nav-link ${activeSection === "activity" ? "selected" : ""}`}
            href="#activity"
          >
            <Icon name="activity" />
            Activity<span className="nav-value">{operations.length || "—"}</span>
          </a>
        </nav>
        <div className="sidebar-bottom">
          <div className="cluster-mini">
            <div className="cluster-mini-top">
              <i
                className={`status-dot ${connected ? (healthStatus === "degraded" ? "lagging" : "up") : "down"}`}
              />
              <span>
                {connected
                  ? healthStatus === "degraded"
                    ? "Cluster degraded"
                    : "Cluster connected"
                  : loading
                    ? "Connecting…"
                    : "Cluster offline"}
              </span>
            </div>
            <p>
              {connected
                ? `${shards.length} shard${shards.length === 1 ? "" : "s"} reporting live index stats`
                : error || "Start the shard nodes and refresh"}
            </p>
          </div>
          <div className="sidebar-footer">
            <span>ShardX Console</span>
            <span>v0.3.0</span>
          </div>
        </div>
      </aside>

      <main id="overview" className="main-area">
        <header className="topbar">
          <div className="breadcrumb">
            <span>ShardX</span>
            <b>/</b>
            <strong>
              {activeSection === "overview"
                ? "Cluster overview"
                : activeSection === "search"
                  ? "Search lab"
                  : activeSection === "topology"
                    ? "Shard topology"
                    : activeSection === "pipeline"
                      ? "Query pipeline"
                      : "Activity"}
            </strong>
          </div>
          <div className="topbar-right">
            <span className="api-address">
              <i className={`status-dot ${connected ? "up" : "down"}`} /> NATIVE GO ROUTES
            </span>
            <button
              className="square-button"
              aria-label="Refresh cluster stats"
              onClick={() => void refresh()}
            >
              <Icon name="refresh" size={15} />
            </button>
            <a
              className="square-button github-link"
              href="https://github.com/Tuhin-SnapD/shardx"
              target="_blank"
              rel="noreferrer"
              aria-label="GitHub repository"
            >
              <Icon name="github" size={15} />
            </a>
          </div>
        </header>

        <div className="page-content">
          <div className="title-row">
            <div>
              <div className="eyebrow">
                <span />
                SEARCH INFRASTRUCTURE · LIVE CONSOLE
              </div>
              <h1>
                {activeSection === "overview"
                  ? "Cluster overview"
                  : activeSection === "search"
                    ? "Search lab"
                    : activeSection === "topology"
                      ? "Shard topology"
                      : activeSection === "pipeline"
                        ? "Query pipeline"
                        : "Recent activity"}
              </h1>
              <p>
                {activeSection === "overview"
                  ? "Operate your distributed index, query across shards, and inspect the ranking path."
                  : activeSection === "search"
                    ? "Run a global BM25 query across the documents indexed on your shard cluster."
                    : activeSection === "topology"
                      ? "Inspect shard health, replica lag, coordinator leadership, and safe primary handoff."
                      : activeSection === "pipeline"
                        ? "Follow how ShardX gathers corpus statistics, scores shards, and merges ranked results."
                        : "Review document indexing and deletion operations performed in this session."}
              </p>
            </div>
            <div className="title-actions">
              <button className="button button-quiet" onClick={() => void refresh()}>
                <Icon name="refresh" size={15} />
                Refresh
              </button>
              {(activeSection === "overview" || activeSection === "search") && (
                <button className="button button-primary" onClick={() => setDialogOpen(true)}>
                  <Icon name="plus" size={15} />
                  Index document
                </button>
              )}
            </div>
          </div>

          {activeSection === "overview" && (
            <section className="metrics-grid" aria-label="Cluster index metrics">
              <Metric
                icon="file"
                label="Documents indexed"
                value={connected ? format(totalDocuments) : "—"}
                detail="Across configured shard nodes"
                loading={loading}
              />
              <Metric
                icon="box"
                label="Indexed terms"
                value={connected ? format(stats.terms) : "—"}
                detail="Shard-local counters combined"
                loading={loading}
              />
              <Metric
                icon="activity"
                label="Index generation"
                value={connected ? format(stats.generation) : "—"}
                detail="Aggregate persisted write generations"
                loading={loading}
              />
              <Metric
                icon="nodes"
                label="Active shards"
                value={connected ? `${shards.length}` : "—"}
                detail={
                  connected
                    ? replicas.length
                      ? `${syncedReplicas}/${replicas.length} replicas in sync`
                      : "No replicas configured"
                    : "Waiting for cluster connection"
                }
                loading={loading}
              />
            </section>
          )}

          {(activeSection === "overview" ||
            activeSection === "search" ||
            activeSection === "topology" ||
            activeSection === "pipeline") && (
            <div className={`content-grid ${activeSection !== "overview" ? "focused-view" : ""}`}>
              {(activeSection === "overview" || activeSection === "search") && (
                <section
                  className="surface search-surface"
                  id={activeSection === "search" ? "search" : undefined}
                >
                  <PanelHeader icon="search" title="Search lab" badge="GLOBAL BM25" />
                  <form className="search-form" onSubmit={(event) => void runSearch(event)}>
                    <Icon name="search" size={18} />
                    <input
                      value={query}
                      onChange={(event) => setQuery(event.target.value)}
                      placeholder="Search indexed documents…"
                      aria-label="Search indexed documents"
                    />
                    <kbd>ENTER</kbd>
                    <button type="submit" disabled={searching}>
                      {searching ? "Searching…" : "Search"}
                    </button>
                  </form>
                  <div className="suggestions">
                    <span>QUICK QUERIES</span>
                    {["distributed search", "BM25 ranking", "shard index"].map((term) => (
                      <button
                        key={term}
                        onClick={() => {
                          setQuery(term);
                          void runSearch(undefined, term);
                        }}
                      >
                        {term}
                      </button>
                    ))}
                  </div>
                  <div className="results-heading">
                    <strong>
                      {searchedQuery ? `Matches for “${searchedQuery}”` : "Ranked results"}
                    </strong>
                    <span>
                      {searching
                        ? "FAN-OUT IN PROGRESS"
                        : searchedQuery
                          ? `${hits.length} RESULT${hits.length === 1 ? "" : "S"}`
                          : "READY WHEN YOU ARE"}
                    </span>
                  </div>
                  {!searchedQuery && (
                    <EmptyState
                      title="Search your distributed index"
                      detail="Queries collect corpus statistics from every shard, score with global BM25 inputs, then merge the top results."
                    />
                  )}
                  {searchedQuery && !searching && !hits.length && (
                    <EmptyState
                      title="No matching documents"
                      detail="Try a broader query or index a document to put the search pipeline to work."
                    />
                  )}
                  {searching && (
                    <div className="search-loading">
                      <span className="spinner" />
                      Collecting corpus stats and scoring shard results…
                    </div>
                  )}
                  {!!hits.length && !searching && (
                    <>
                      <div className="hit-list">
                        {pageHits.map((hit, index) => (
                          <article className="hit-card" key={hit.document.id}>
                            <div className="hit-top">
                              <code>{hit.document.id}</code>
                              <span className="rank-tag">
                                BM25 · #{(currentPage - 1) * searchPageSize + index + 1}
                              </span>
                              <span className="score">
                                <span className="score-bar">
                                  <i
                                    style={{
                                      width: `${Math.max(4, (hit.score / topScore) * 100)}%`,
                                    }}
                                  />
                                </span>
                                {hit.score.toFixed(4)}
                              </span>
                            </div>
                            <h3>{hit.document.title || "Untitled document"}</h3>
                            <p>{hit.document.content}</p>
                            <div className="hit-footer">
                              <span>GLOBAL CORPUS RANK</span>
                              <button onClick={() => void deleteDocument(hit.document.id)}>
                                Delete document
                              </button>
                            </div>
                          </article>
                        ))}
                      </div>
                      {hits.length > searchPageSize && (
                        <nav className="pagination" aria-label="Search result pages">
                          <span className="pagination-count">
                            Showing {firstVisibleHit}–{lastVisibleHit} of {hits.length}
                          </span>
                          <div className="pagination-controls">
                            <button
                              className="page-step"
                              type="button"
                              aria-label="Previous page"
                              disabled={currentPage === 1}
                              onClick={() => setCurrentPage((page) => Math.max(1, page - 1))}
                            >
                              ←
                            </button>
                            <label className="page-picker">
                              PAGE{" "}
                              <select
                                aria-label="Search results page"
                                value={currentPage}
                                onChange={(event) => setCurrentPage(Number(event.target.value))}
                              >
                                {Array.from({ length: pageCount }, (_, index) => (
                                  <option key={index + 1} value={index + 1}>
                                    {index + 1}
                                  </option>
                                ))}
                              </select>{" "}
                              OF {pageCount}
                            </label>
                            <button
                              className="page-step"
                              type="button"
                              aria-label="Next page"
                              disabled={currentPage === pageCount}
                              onClick={() =>
                                setCurrentPage((page) => Math.min(pageCount, page + 1))
                              }
                            >
                              →
                            </button>
                          </div>
                        </nav>
                      )}
                    </>
                  )}
                  {error && (
                    <div className="inline-error" role="alert">
                      {error}
                    </div>
                  )}
                </section>
              )}

              <div className={`right-rail ${activeSection !== "overview" ? "focused-view" : ""}`}>
                {(activeSection === "overview" || activeSection === "topology") && (
                  <section
                    className="surface topology-surface"
                    id={activeSection === "topology" ? "topology" : undefined}
                  >
                    <PanelHeader
                      icon="nodes"
                      title="Shard topology"
                      badge={coordination.mode === "etcd" ? "ETCD ELECTION" : "STATIC ROUTING"}
                    />
                    <div className="topology-copy">
                      Document IDs route by <code>FNV-1a(id) mod N</code>. Writes sync to replicas;
                      search fans out to primaries.
                    </div>
                    <div className="coordination-card">
                      <div className="coordination-head">
                        <span>COORDINATOR MEMBERSHIP</span>
                        <b
                          className={
                            coordination.state === "leader" || coordination.state === "active"
                              ? "coordination-ready"
                              : "coordination-waiting"
                          }
                        >
                          {coordination.state.toUpperCase()}
                        </b>
                      </div>
                      <div className="coordination-details">
                        <span>
                          MODE <strong>{coordination.mode.toUpperCase()}</strong>
                        </span>
                        <span>
                          LEADER TERM <strong>{coordination.term || "—"}</strong>
                        </span>
                        <span>
                          MEMBERS{" "}
                          <strong>
                            {coordination.mode === "etcd" ? coordination.members?.length || 0 : 1}
                          </strong>
                        </span>
                        <span>
                          LEASE TTL{" "}
                          <strong>
                            {coordination.lease_ttl_seconds
                              ? `${coordination.lease_ttl_seconds}s`
                              : "—"}
                          </strong>
                        </span>
                      </div>
                      <small>
                        {coordination.mode === "etcd"
                          ? `LEADER ${coordination.leader_id || "ELECTION IN PROGRESS"} · THIS NODE ${coordination.node_id || "—"}`
                          : "LOCAL COORDINATOR · NO ETCD LEASE"}
                      </small>
                      {coordination.members?.length ? (
                        <div className="coordination-members">
                          {coordination.members.map((member) => (
                            <span
                              key={member.id}
                              className={
                                member.id === coordination.leader_id ? "member-leader" : ""
                              }
                            >
                              <i className="status-dot up" />
                              {member.id}
                              {member.id === coordination.leader_id ? " · LEADER" : ""}
                            </span>
                          ))}
                        </div>
                      ) : null}
                    </div>
                    <div className="shard-stack">
                      {loading && <div className="quiet-state">Discovering configured shards…</div>}
                      {!loading && !shards.length && (
                        <div className="quiet-state">
                          {connected ? "No shard nodes returned" : "Shard topology is unavailable"}
                        </div>
                      )}
                      {shards.map((shard) => (
                        <article className="shard-card" key={shard.id}>
                          <div className="shard-cube">{String(shard.id).padStart(2, "0")}</div>
                          <div className="shard-main">
                            <strong>Shard {shard.id}</strong>
                            <span>PRIMARY · {shard.primary_address || "PEBBLE INDEX"}</span>
                          </div>
                          <span
                            className={`health ${shard.primary_healthy ? "" : "health-down"}`}
                            title={shard.primary_error}
                          >
                            <i className={`status-dot ${shard.primary_healthy ? "up" : "down"}`} />
                            {shard.primary_healthy ? "HEALTHY" : "UNAVAILABLE"}
                          </span>
                          <div className="shard-details">
                            <span>
                              DOCS <b>{format(shard.stats.documents)}</b>
                            </span>
                            <span>
                              TERMS <b>{format(shard.stats.terms)}</b>
                            </span>
                            <span>
                              GEN <b>{format(shard.stats.generation)}</b>
                            </span>
                          </div>
                          {shard.replicas?.length ? (
                            shard.replicas.map((replica) => (
                              <div className="replica-row" key={replica.id}>
                                <span
                                  className={`replica-dot ${replica.healthy ? "up" : replica.error ? "down" : "lagging"}`}
                                />
                                <strong>{replica.id}</strong>
                                <span
                                  className={`replica-state ${replica.healthy ? "up" : replica.error ? "down" : "lagging"}`}
                                >
                                  {replica.healthy
                                    ? "SYNCED"
                                    : replica.error
                                      ? "UNAVAILABLE"
                                      : "LAGGING"}
                                </span>
                                <small>
                                  SEQ {format(replica.sequence)} · LAG {format(replica.lag)}
                                </small>
                                <button
                                  className="promote-button"
                                  type="button"
                                  title={shard.promotion_reason || "Promote synchronized replica"}
                                  disabled={!shard.promotion_ready || promotingShard !== null}
                                  onClick={() => void promoteReplica(shard)}
                                >
                                  {promotingShard === shard.id ? "SWITCHING…" : "MAKE PRIMARY"}
                                </button>
                              </div>
                            ))
                          ) : (
                            <div className="replica-row replica-empty">
                              <span className="replica-dot" />
                              <strong>REPLICA</strong>
                              <span className="replica-state">NOT CONFIGURED</span>
                            </div>
                          )}
                          {!shard.promotion_ready && shard.promotion_reason && (
                            <small className="promotion-hint">{shard.promotion_reason}</small>
                          )}
                        </article>
                      ))}
                    </div>
                    <div className="topology-footer">
                      <span>COORDINATOR API</span>
                      <strong>
                        <i className={`status-dot ${connected ? "up" : "down"}`} />
                        {connected ? "CONNECTED" : "UNAVAILABLE"}
                      </strong>
                    </div>
                  </section>
                )}

                {(activeSection === "overview" || activeSection === "pipeline") && (
                  <section
                    className="surface pipeline-surface"
                    id={activeSection === "pipeline" ? "pipeline" : undefined}
                  >
                    <PanelHeader icon="flow" title="Query pipeline" badge="PER REQUEST" />
                    <div className="pipeline-list">
                      <PipelineStep
                        number="01"
                        title="Collect corpus statistics"
                        detail="Docs · token count · term document frequency"
                      />
                      <PipelineStep
                        number="02"
                        title="Score on every shard"
                        detail="Parallel gRPC · global BM25 inputs"
                      />
                      <PipelineStep
                        number="03"
                        title="Merge ranked hits"
                        detail="Generation checks · bounded retry"
                      />
                    </div>
                    <div className="pipeline-note">
                      <span />
                      SNAPSHOT RETRIES UP TO 3×
                    </div>
                  </section>
                )}
              </div>
            </div>
          )}

          {(activeSection === "overview" || activeSection === "activity") && (
            <div className={`bottom-grid ${activeSection !== "overview" ? "focused-view" : ""}`}>
              {activeSection === "overview" && (
                <section className="surface architecture-surface">
                  <PanelHeader
                    icon="box"
                    title="What happens on a search"
                    badge="SHARDX ARCHITECTURE"
                  />
                  <div className="architecture-steps">
                    <ArchitectureStep
                      number="01"
                      title="Route documents"
                      detail="FNV-1a assigns stable IDs to a fixed logical shard."
                    />
                    <ArchitectureStep
                      number="02"
                      title="Measure the corpus"
                      detail="The coordinator gathers counts and term frequencies from all shards."
                    />
                    <ArchitectureStep
                      number="03"
                      title="Rank globally"
                      detail="Each shard scores locally with shared BM25 statistics; results are merged."
                    />
                  </div>
                </section>
              )}
              {(activeSection === "overview" || activeSection === "activity") && (
                <section
                  className="surface activity-surface"
                  id={activeSection === "activity" ? "activity" : undefined}
                >
                  <PanelHeader icon="clock" title="Recent activity" badge="THIS SESSION" />
                  {operations.length ? (
                    <div className="activity-list">
                      {operations.map((op, i) => (
                        <div className="activity-row" key={`${op.id}-${i}`}>
                          <span className={`activity-icon ${op.kind}`}>
                            <Icon name={op.kind === "index" ? "plus" : "close"} size={13} />
                          </span>
                          <span className="activity-copy">
                            <strong>{op.label}</strong>
                            <code>{op.id}</code>
                          </span>
                          <time>{op.time}</time>
                        </div>
                      ))}
                    </div>
                  ) : (
                    <div className="activity-empty">
                      <span className="activity-empty-icon">
                        <Icon name="clock" size={17} />
                      </span>
                      <strong>No operations yet</strong>
                      <p>Index or delete a document to see activity here.</p>
                    </div>
                  )}
                </section>
              )}
            </div>
          )}
          {activeSection === "overview" && (
            <footer className="page-footer">
              <span>SHARDX · GO ROUTES · GRPC SHARDS · PEBBLE</span>
              <span>SHARD PRIMARY PROMOTION · ELASTIC RESHARDING ARE ROADMAP ITEMS</span>
            </footer>
          )}
        </div>
      </main>

      {dialogOpen && (
        <div
          className="modal-backdrop"
          role="presentation"
          onMouseDown={(event) => {
            if (event.target === event.currentTarget) setDialogOpen(false);
          }}
        >
          <form className="document-modal" onSubmit={(event) => void saveDocument(event)}>
            <div className="modal-heading">
              <div>
                <span className="modal-eyebrow">DOCUMENT INGESTION</span>
                <h2>Index a document</h2>
              </div>
              <button
                className="modal-close"
                type="button"
                onClick={() => setDialogOpen(false)}
                aria-label="Close"
              >
                <Icon name="close" />
              </button>
            </div>
            <label>
              Document ID
              <input
                required
                maxLength={256}
                value={doc.id}
                onChange={(event) => setDoc({ ...doc, id: event.target.value })}
                placeholder="architecture-notes-01"
              />
              <small>The ID selects its shard through FNV-1a routing.</small>
            </label>
            <label>
              Title
              <input
                required
                maxLength={1000}
                value={doc.title}
                onChange={(event) => setDoc({ ...doc, title: event.target.value })}
                placeholder="A clear title for your document"
              />
            </label>
            <label>
              Content
              <textarea
                required
                maxLength={1000000}
                value={doc.content}
                onChange={(event) => setDoc({ ...doc, content: event.target.value })}
                placeholder="Paste the text you want to index…"
                rows={6}
              />
              <small>Persisted by the selected shard's local Pebble index.</small>
            </label>
            <div className="modal-actions">
              <button
                className="button button-quiet"
                type="button"
                onClick={() => setDialogOpen(false)}
              >
                Cancel
              </button>
              <button className="button button-primary" disabled={saving}>
                {saving ? "Indexing…" : "Index document"}
              </button>
            </div>
          </form>
        </div>
      )}
      {toast && (
        <div className="toast" role="status">
          <Icon name="check" size={15} />
          {toast}
        </div>
      )}
    </div>
  );
}

function Metric({
  icon,
  label,
  value,
  detail,
  loading,
}: {
  icon: string;
  label: string;
  value: string;
  detail: string;
  loading: boolean;
}) {
  return (
    <article className="metric-card">
      <div className="metric-head">
        <span>{label}</span>
        <i>
          <Icon name={icon} size={15} />
        </i>
      </div>
      <strong>{loading && value === "—" ? <span className="skeleton" /> : value}</strong>
      <small>{detail}</small>
    </article>
  );
}

function PanelHeader({ icon, title, badge }: { icon: string; title: string; badge: string }) {
  return (
    <div className="panel-head">
      <div className="panel-title">
        <Icon name={icon} />
        <strong>{title}</strong>
      </div>
      <span className="panel-badge">{badge}</span>
    </div>
  );
}

function EmptyState({ title, detail }: { title: string; detail: string }) {
  return (
    <div className="empty-state">
      <span className="empty-icon">
        <Icon name="search" size={18} />
      </span>
      <strong>{title}</strong>
      <p>{detail}</p>
    </div>
  );
}

function PipelineStep({
  number,
  title,
  detail,
}: {
  number: string;
  title: string;
  detail: string;
}) {
  return (
    <div className="pipeline-step">
      <span className="step-index">{number}</span>
      <span>
        <strong>{title}</strong>
        <small>{detail}</small>
      </span>
    </div>
  );
}

function ArchitectureStep({
  number,
  title,
  detail,
}: {
  number: string;
  title: string;
  detail: string;
}) {
  return (
    <article className="architecture-step">
      <span>{number}</span>
      <div>
        <strong>{title}</strong>
        <p>{detail}</p>
      </div>
    </article>
  );
}
