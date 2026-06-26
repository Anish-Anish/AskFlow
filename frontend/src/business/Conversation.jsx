import { useEffect, useState } from "react";
import Icon from "../components/Icons.jsx";
import { api } from "../lib/api.js";
import { usePoll } from "../lib/hooks.js";
import AnswerCard from "./AnswerCard.jsx";
import Journey from "./Journey.jsx";

const SETTLED = ["live", "rejected", "failed", "stopped"];

export default function Conversation({ id, onAskAgain, onLive }) {
  const [settled, setSettled] = useState(false);
  const status = usePoll(() => api.status(id), { every: settled ? 8000 : 2000, key: id });
  const current = status.data;
  const answer = usePoll(() => api.answer(id), {
    every: 3000,
    key: id,
    enabled: current?.status === "live",
  });

  useEffect(() => {
    if (current) setSettled(SETTLED.includes(current.status));
    if (current?.status === "live") onLive(id, true);
  }, [current?.status]);

  if (!current) {
    return (
      <div className="biz-thread">
        {status.error ? (
          <div className="biz-note bad">This question could not be loaded: {status.error.message}</div>
        ) : (
          <div className="biz-note">
            <span className="spinner" /> Loading…
          </div>
        )}
      </div>
    );
  }

  return (
    <div className="biz-thread">
      <div className="biz-question rise">{current.question}</div>

      <div className="biz-reply rise">
        <span className="biz-reply-mark">
          <Icon name="spark" size={16} />
        </span>
        <div className="biz-reply-body">
          {current.reused_from && <Reused request={current} />}
          <Journey steps={current.journey_steps} />
          <Progress request={current} onAskAgain={onAskAgain} />
          {current.status === "live" && current.running === false && (
            <div className="biz-state problem">
              <Icon name="alert" />
              <div>
                <b>This is not updating any more</b>
                <span>The live job has stopped. These are the last numbers it wrote.</span>
                <button onClick={() => onAskAgain(current.question)}>Ask again</button>
              </div>
            </div>
          )}
          {current.status === "live" && answer.data && <AnswerCard answer={answer.data} />}
          {current.status === "live" && !answer.data && (
            <div className="biz-note">
              <span className="spinner" /> Reading your numbers…
            </div>
          )}
        </div>
      </div>
    </div>
  );
}

// The question repeats an earlier one, so nothing new is built or reviewed.
function Reused({ request }) {
  const narrowed = request.narrowed ?? [];
  return (
    <div className="biz-reused">
      <Icon name="book" size={16} />
      <span>
        {narrowed.length > 0
          ? "An approved answer already covers this, so no new review was needed."
          : request.status === "live"
            ? "This was asked before and is already approved, so here is the live answer."
            : "The same question is already with the engineer. You will get the same answer."}
        {narrowed.length > 0 && <small>Showing only: {narrowed.join(" · ")}</small>}
        {request.reused_question && <small>Earlier question: “{request.reused_question}”</small>}
      </span>
    </div>
  );
}

function Progress({ request, onAskAgain }) {
  const { status, correction_attempts: attempts } = request;

  if (status === "generating" || status === "validating") {
    return (
      <div className="biz-state busy">
        <span className="spinner" />
        <div>
          <b>Building your answer</b>
          <span>
            {attempts ? `Fixing a small problem (try ${attempts})…` : "This can take a little while."}
          </span>
        </div>
      </div>
    );
  }
  if (status === "pending_review") {
    return (
      <div className="biz-state waiting">
        <Icon name="clock" />
        <div>
          <b>A data engineer is checking your request</b>
          <span>Your answer appears here as soon as it is approved.</span>
        </div>
      </div>
    );
  }
  if (status === "approved" || status === "deploying") {
    return (
      <div className="biz-state busy">
        <span className="spinner" />
        <div>
          <b>Approved</b>
          <span>Connecting your live data…</span>
        </div>
      </div>
    );
  }
  if (status === "stopped") {
    return (
      <div className="biz-state problem">
        <Icon name="alert" />
        <div>
          <b>The data engineer stopped this answer</b>
          <span>It is no longer updating.</span>
          <button onClick={() => onAskAgain(request.question)}>Ask again</button>
        </div>
      </div>
    );
  }
  if (status === "rejected" || status === "failed") {
    return (
      <div className="biz-state problem">
        <Icon name="alert" />
        <div>
          <b>{status === "rejected" ? "The engineer sent this back" : "This could not be built"}</b>
          <span>{request.rejection_reason || "Please reword your question and try again."}</span>
          <button onClick={() => onAskAgain(request.question)}>Edit and ask again</button>
        </div>
      </div>
    );
  }
  return null;
}
