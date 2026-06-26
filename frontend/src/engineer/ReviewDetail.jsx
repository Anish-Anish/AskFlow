import { useState } from "react";
import Icon from "../components/Icons.jsx";
import { api, approve } from "../lib/api.js";
import { timeAgo } from "../lib/format.js";
import { usePoll } from "../lib/hooks.js";
import Checks from "./Checks.jsx";
import { CodeEditor, CodeView } from "./Code.jsx";
import DeployLog from "./DeployLog.jsx";
import SampleRows from "./SampleRows.jsx";

const REASONS = [
  "Please say which time period you need.",
  "Please say which stores or regions to include.",
  "This data is not available in our database.",
];

export default function ReviewDetail({ item, user, showToast, onDeploying, onChanged }) {
  const id = item.request_id;
  const detail = usePoll(() => api.detail(id), { key: id });
  const [tab, setTab] = useState("yaml");
  const [draft, setDraft] = useState(null); // text while editing, null when reading
  const [reason, setReason] = useState(null); // text while rejecting, null otherwise
  const [problems, setProblems] = useState([]);
  const [steps, setSteps] = useState([]);
  const [deploy, setDeploy] = useState(null); // null | "running" | "done" | "failed"
  const [busy, setBusy] = useState(false);
  const [blocked, setBlocked] = useState("");
  const data = detail.data;

  if (!data) {
    return (
      <section className="eng-detail">
        <div className="eng-card">
          {detail.error ? `Could not load: ${detail.error.message}` : "Loading…"}
        </div>
      </section>
    );
  }

  async function save() {
    setBusy(true);
    try {
      const result = await api.save(id, draft, user.name);
      if (result.valid) {
        setDraft(null);
        setProblems([]);
        detail.refresh();
        showToast("Saved and re-checked. Nothing is deployed yet.", "good");
      } else {
        setProblems(result.validation_errors);
      }
    } catch (error) {
      showToast(`Not saved: ${error.message}`, "bad");
    } finally {
      setBusy(false);
    }
  }

  async function sendBack() {
    setBusy(true);
    try {
      await api.reject(id, user.name, reason.trim());
      showToast("Sent back to the business user.", "good");
      onChanged();
    } catch (error) {
      showToast(`Not sent: ${error.message}`, "bad");
    } finally {
      setBusy(false);
    }
  }

  async function deployNow() {
    onDeploying();
    setDeploy("running");
    setSteps([]);
    setBlocked("");
    let started = false;
    try {
      await approve(id, user.name, (step) => {
        started = true;
        if (step.name === "finished") setDeploy(step.status === "done" ? "done" : "failed");
        else setSteps((old) => [...old, step]);
      });
    } catch (error) {
      setDeploy(started ? "failed" : null); // refused before any step ran
      setBlocked(error.message);
    } finally {
      onChanged();
    }
  }

  async function answerWithExisting(existingId) {
    setBusy(true);
    try {
      await api.useExisting(id, existingId, user.name);
      showToast("The business user now sees the running answer.", "good");
      onChanged();
    } catch (error) {
      showToast(`Not done: ${error.message}`, "bad");
    } finally {
      setBusy(false);
    }
  }

  const errors = problems.length ? problems : data.validation_errors;

  return (
    <section className="eng-detail">
      <div className="eng-card eng-summary">
        <div className="eng-summary-head">
          <h2>{data.pipeline_name}</h2>
          <span className={`eng-tag ${deploy === "done" ? "good" : deploy === "failed" ? "bad" : "warn"}`}>
            {deploy === "done" ? "Live" : deploy === "failed" ? "Failed" : deploy ? "Deploying" : "Waiting for you"}
          </span>
        </div>
        <blockquote>“{data.question}”</blockquote>
        {data.asked_times > 1 && (
          <p className="eng-asked">Asked {data.asked_times} times. One approval answers them all.</p>
        )}
        <dl>
          <div>
            <dt>Asked by</dt>
            <dd>
              {item.requested_by} · {timeAgo(item.minutes_ago)}
            </dd>
          </div>
          <div>
            <dt>Reads</dt>
            <dd>
              {data.source_tables.map((table) => (
                <code key={table}>{table}</code>
              ))}
            </dd>
          </div>
          <div>
            <dt>Writes</dt>
            <dd>
              {data.sink_targets.map((target) => (
                <code key={target}>{target}</code>
              ))}
            </dd>
          </div>
          {data.model_info.model_name && (
            <div>
              <dt>Written by</dt>
              <dd>{data.model_info.model_name}</dd>
            </div>
          )}
          {data.model_info.correction_attempts > 0 && (
            <div>
              <dt>AI retries</dt>
              <dd>{data.model_info.correction_attempts}</dd>
            </div>
          )}
        </dl>
        <ul className="eng-checks">
          {data.validation_checks.map((check) => (
            <li key={check} className="good">
              <Icon name="check" size={13} /> {check}
            </li>
          ))}
          {errors.map((error) => (
            <li key={error} className="bad">
              <Icon name="x" size={13} /> {error}
            </li>
          ))}
        </ul>
      </div>

      {(deploy || steps.length > 0) && <DeployLog steps={steps} state={deploy} />}
      {blocked && <div className="eng-card eng-blocked rise">{blocked}</div>}
      {!deploy && <Checks data={data} busy={busy} onUseExisting={answerWithExisting} />}
      {!deploy && <SampleRows key={data.pipeline_yaml} id={id} />}

      <div className="eng-card eng-code-card">
        <div className="eng-tabs">
          <button className={tab === "yaml" ? "active" : ""} onClick={() => setTab("yaml")}>
            Pipeline (YAML)
          </button>
          <button className={tab === "sql" ? "active" : ""} onClick={() => setTab("sql")}>
            Postgres SQL
          </button>
          <span>{draft === null ? "Read only" : "Editing"}</span>
        </div>
        {tab === "sql" ? (
          <CodeView code={data.pipeline_sql} language="sql" />
        ) : draft === null ? (
          <CodeView code={data.pipeline_yaml} language="yaml" />
        ) : (
          <CodeEditor value={draft} onChange={setDraft} />
        )}
      </div>

      {reason !== null && (
        <div className="eng-card eng-reject rise">
          <label htmlFor="reason">Why are you sending it back? The business user will read this.</label>
          <textarea id="reason" rows={3} value={reason} onChange={(event) => setReason(event.target.value)} />
          <div className="eng-reasons">
            {REASONS.map((text) => (
              <button key={text} onClick={() => setReason(text)}>
                {text}
              </button>
            ))}
          </div>
          <div className="eng-row">
            <button className="eng-btn danger" disabled={busy || reason.trim().length < 3} onClick={sendBack}>
              Send back
            </button>
            <button className="eng-btn ghost" onClick={() => setReason(null)}>
              Cancel
            </button>
          </div>
        </div>
      )}

      {!deploy && reason === null && (
        <div className="eng-actions">
          {draft === null ? (
            <>
              <button className="eng-btn primary" onClick={deployNow}>
                <Icon name="rocket" size={16} /> Approve &amp; deploy
              </button>
              <button
                className="eng-btn ghost"
                onClick={() => {
                  setTab("yaml");
                  setDraft(data.pipeline_yaml);
                }}
              >
                <Icon name="code" size={16} /> Edit
              </button>
              <button className="eng-btn danger-ghost" onClick={() => setReason("")}>
                Reject
              </button>
            </>
          ) : (
            <>
              <button className="eng-btn primary" disabled={busy} onClick={save}>
                {busy ? <span className="spinner" /> : <Icon name="check" size={16} />} Save &amp; re-check
              </button>
              <button
                className="eng-btn ghost"
                onClick={() => {
                  setDraft(null);
                  setProblems([]);
                }}
              >
                Cancel
              </button>
            </>
          )}
        </div>
      )}
    </section>
  );
}
