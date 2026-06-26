import { useState } from "react";
import Icon from "../components/Icons.jsx";

const day = (iso) =>
  iso ? new Date(iso).toLocaleDateString("en-GB", { day: "numeric", month: "short" }) : "";

export default function Library({ library, pinned, onPin, onOpen }) {
  const [search, setSearch] = useState("");
  const answers = library.data?.answers ?? [];
  const wanted = search.trim().toLowerCase();
  const shown = answers
    .filter((answer) => `${answer.title} ${answer.question}`.toLowerCase().includes(wanted))
    .sort((a, b) => pinned.has(b.request_id) - pinned.has(a.request_id));

  return (
    <section className="biz-library rise">
      <h1>Answers library</h1>
      <p>Approved answers that are running now. Everyone can open them; no new request is needed.</p>

      <label className="biz-search">
        <Icon name="search" size={16} />
        <input
          value={search}
          onChange={(event) => setSearch(event.target.value)}
          placeholder="Search answers"
          aria-label="Search answers"
        />
      </label>

      {library.error && !library.data && (
        <div className="biz-note bad">The server is not reachable.</div>
      )}
      {library.data && answers.length === 0 && (
        <div className="biz-note">No approved answers yet. They appear here after approval.</div>
      )}
      {answers.length > 0 && shown.length === 0 && (
        <div className="biz-note">Nothing matches “{search}”.</div>
      )}

      <ul>
        {shown.map((answer) => {
          const isPinned = pinned.has(answer.request_id);
          return (
            <li key={answer.request_id}>
              <button className="biz-card-open" onClick={() => onOpen(answer.request_id)}>
                <b>{answer.title}</b>
                <span>{answer.question}</span>
                {answer.any_period && (
                  <em>Works for any time period: just ask, for example, “last 2 hours”.</em>
                )}
                <small className={answer.running === false ? "stopped" : ""}>
                  <i className="live-dot" /> {answer.running === false ? "Not updating" : "Live"} ·
                  Approved by {answer.approved_by || "—"}
                  {answer.approved_at && ` on ${day(answer.approved_at)}`}
                  {answer.asked_times > 1 && ` · asked ${answer.asked_times} times`}
                </small>
              </button>
              <button
                className={`biz-pin ${isPinned ? "on" : ""}`}
                onClick={() => onPin(answer.request_id, !isPinned)}
                aria-pressed={isPinned}
                title={isPinned ? "Unpin" : "Pin to the top"}
              >
                <Icon name="star" size={16} />
              </button>
            </li>
          );
        })}
      </ul>
    </section>
  );
}
