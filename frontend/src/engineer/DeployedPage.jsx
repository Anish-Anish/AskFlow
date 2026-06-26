import { useState } from "react";
import { api } from "../lib/api.js";
import { timeAgo } from "../lib/format.js";
import { usePoll } from "../lib/hooks.js";
import { Empty } from "./ReviewPage.jsx";

export default function DeployedPage({ user, showToast }) {
  const deployed = usePoll(api.deployed, { every: 5000, key: "deployed" });
  const [confirmId, setConfirmId] = useState(null);

  async function stop(id) {
    if (confirmId !== id) {
      setConfirmId(id);
      return;
    }
    setConfirmId(null);
    try {
      await api.stop(id, user.name);
      showToast("Pipeline stopped.", "good");
      deployed.refresh();
    } catch (error) {
      showToast(error.message, "bad");
    }
  }

  const items = deployed.data?.deployed ?? [];

  if (deployed.error && !deployed.data)
    return <Empty icon="alert" title="Server not reachable" text="Start the server, then reload." />;
  if (deployed.loading) return <Empty icon="clock" title="Loading…" text="" />;
  if (items.length === 0)
    return (
      <Empty icon="rocket" title="Nothing deployed yet" text="Approved pipelines will be listed here." />
    );

  return (
    <div className="eng-grid">
      {items.map((item) => {
        const running = item.state.toUpperCase() === "RUNNING";
        return (
          <article key={item.request_id} className="eng-card eng-pipeline rise">
            <header>
              <h2>{item.pipeline_name}</h2>
              <span className={`eng-tag ${running ? "good" : "warn"}`}>
                <i className={running ? "live-dot" : ""} />
                {running ? "Running" : item.state.replace(/_/g, " ").toLowerCase()}
              </span>
            </header>
            <p className="eng-big">
              {(item.result_table ? item.rows_total : item.alerts_sent).toLocaleString("en-IN")}
              <small>{item.result_table ? " rows in the results table" : " alerts sent"}</small>
            </p>
            <dl>
              <dt>Results table</dt>
              <dd>
                <code>{item.result_table || "alerts only"}</code>
              </dd>
              <dt>Asked by</dt>
              <dd>{item.requested_by}</dd>
              <dt>Approved by</dt>
              <dd>{item.reviewed_by || "—"}</dd>
              <dt>Schedule</dt>
              <dd>
                <code>{item.schedule_id ? item.schedule_id.slice(0, 12) : "—"}</code>
              </dd>
              <dt>GitHub commit</dt>
              <dd>
                <code>{item.github_commit_sha || "—"}</code>
              </dd>
              <dt>Requested</dt>
              <dd>{timeAgo(item.minutes_ago)}</dd>
            </dl>
            <button
              className={`eng-btn ${confirmId === item.request_id ? "danger" : "danger-ghost"} eng-stop`}
              onClick={() => stop(item.request_id)}
              onBlur={() => setConfirmId(null)}
            >
              {confirmId === item.request_id ? "Press again to stop" : "Stop pipeline"}
            </button>
          </article>
        );
      })}
    </div>
  );
}
