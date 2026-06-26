import { useState } from "react";
import { api } from "../lib/api.js";
import { usePoll } from "../lib/hooks.js";

const TABLES = ["orders", "order_items", "returns", "inventory", "payments"];
const number = (value) => Math.round(value ?? 0).toLocaleString("en-IN");

export default function MonitorPage() {
  const [table, setTable] = useState(TABLES[0]);
  const metrics = usePoll(api.metrics, { every: 3000, key: "metrics" });
  const feed = usePoll(() => api.events(table), { every: 5000, key: table });
  const data = metrics.data;
  const pipelines = data?.pipelines ?? [];
  const tiles = [
    ["Live pipelines", number(data?.active_pipelines)],
    ["Alerts sent", number(pipelines.reduce((sum, pipeline) => sum + pipeline.alerts_sent, 0))],
    ["Scheduler", data?.scheduler.running ? "Running" : "Stopped"],
    ["Runs every", `${data?.scheduler.interval_seconds} s`],
  ];

  return (
    <div className="eng-monitor">
      <dl className="eng-tiles">
        {tiles.map(([label, value]) => (
          <div key={label} className="eng-card">
            <dt>{label}</dt>
            <dd>{data ? value : "—"}</dd>
          </div>
        ))}
      </dl>

      <div className="eng-card">
        <h3>Last run of each pipeline</h3>
        {pipelines.length === 0 && <p className="eng-quiet">No pipelines are running.</p>}
        {pipelines.length > 0 && (
          <div className="eng-runs">
            <table>
              <thead>
                <tr>
                  <th>Pipeline</th>
                  <th>Last run</th>
                  <th>Took</th>
                  <th>Rows now</th>
                  <th>Rows changed</th>
                  <th>Alerts sent</th>
                  <th>Result</th>
                </tr>
              </thead>
              <tbody>
                {pipelines.map((pipeline) => (
                  <Run key={pipeline.request_id} run={pipeline} />
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>

      <div className="eng-card">
        <div className="eng-feed-head">
          <h3>Latest database changes</h3>
          <div className="eng-segments" role="tablist">
            {TABLES.map((name) => (
              <button
                key={name}
                role="tab"
                aria-selected={table === name}
                className={table === name ? "active" : ""}
                onClick={() => setTable(name)}
              >
                {name}
              </button>
            ))}
          </div>
        </div>
        {!feed.data && !feed.error && <p className="eng-quiet">Loading changes…</p>}
        {feed.error && <p className="eng-quiet">Could not read changes: {feed.error.message}</p>}
        {feed.data && feed.data.events.length === 0 && (
          <p className="eng-quiet">No changes seen for “{table}” yet.</p>
        )}
        <ul className="eng-feed">
          {(feed.data?.events ?? []).map((event, index) => (
            <li key={`${event.timestamp}-${index}`}>
              <time>{event.timestamp}</time>
              <span className="eng-tag">{event.change}</span>
              <code>{event.summary}</code>
            </li>
          ))}
        </ul>
      </div>
    </div>
  );
}

function Run({ run }) {
  const time = run.last_run_at ? new Date(run.last_run_at).toLocaleTimeString("en-IN") : "—";
  return (
    <>
      <tr>
        <td>{run.pipeline_name}</td>
        <td>{time}</td>
        <td>{run.duration_ms} ms</td>
        <td>{number(run.rows_total)}</td>
        <td>{number(run.rows_written + run.rows_deleted)}</td>
        <td>{number(run.alerts_sent)}</td>
        <td>
          <span className={`eng-tag ${run.last_error ? "bad" : "good"}`}>
            {run.last_error ? "Failed" : "OK"}
          </span>
        </td>
      </tr>
      {run.last_error && (
        <tr>
          <td className="error" colSpan={7}>
            {run.last_error}
          </td>
        </tr>
      )}
    </>
  );
}
