import { useState } from "react";
import Icon from "../components/Icons.jsx";
import { timeAgo } from "../lib/format.js";
import ReviewDetail from "./ReviewDetail.jsx";

export default function ReviewPage({ queue, user, showToast }) {
  const [chosen, setChosen] = useState(null);
  const [deploying, setDeploying] = useState(null); // stays on screen after it leaves the queue
  const items = queue.data?.queue ?? [];
  const active =
    deploying ?? items.find((item) => item.request_id === chosen) ?? items[0] ?? null;

  if (queue.error && !queue.data) {
    return <Empty icon="alert" title="Server not reachable" text="Start the server, then reload." />;
  }
  if (!active) {
    return queue.loading ? (
      <Empty icon="clock" title="Loading…" text="" />
    ) : (
      <Empty
        icon="check"
        title="Nothing to review"
        text="New requests from business users appear here on their own."
      />
    );
  }

  return (
    <div className="eng-review">
      <ul className="eng-queue">
        {items.map((item) => (
          <li key={item.request_id}>
            <button
              className={item.request_id === active.request_id ? "active" : ""}
              onClick={() => {
                setDeploying(null);
                setChosen(item.request_id);
              }}
            >
              <b>{item.pipeline_name}</b>
              <span>{item.question}</span>
              <small>
                {item.requested_by} · {timeAgo(item.minutes_ago)}
                {item.asked_times > 1 && <em>asked ×{item.asked_times}</em>}
                {item.correction_attempts > 0 && <em>fixed ×{item.correction_attempts}</em>}
              </small>
            </button>
          </li>
        ))}
        {items.length === 0 && <li className="eng-queue-none">Queue is empty.</li>}
      </ul>

      <ReviewDetail
        key={active.request_id}
        item={active}
        user={user}
        showToast={showToast}
        onDeploying={() => setDeploying(active)}
        onChanged={queue.refresh}
      />
    </div>
  );
}

export function Empty({ icon, title, text }) {
  return (
    <div className="eng-empty rise">
      <span>
        <Icon name={icon} size={26} />
      </span>
      <h2>{title}</h2>
      {text && <p>{text}</p>}
    </div>
  );
}
