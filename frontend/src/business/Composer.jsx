import { useLayoutEffect, useRef } from "react";
import Icon from "../components/Icons.jsx";

export default function Composer({ value, onChange, onSend, sending, answered, onOpen }) {
  const field = useRef(null);

  useLayoutEffect(() => {
    const box = field.current;
    box.style.height = "auto";
    box.style.height = `${Math.min(box.scrollHeight, 140)}px`;
  }, [value]);

  function onKeyDown(event) {
    if (event.key === "Enter" && !event.shiftKey) {
      event.preventDefault();
      onSend(value);
    }
  }

  return (
    <div className="biz-composer-wrap">
      {answered.length > 0 && (
        <div className="biz-hint rise">
          <span>Already answered?</span>
          {answered.map((answer) => (
            <button key={answer.request_id} type="button" onClick={() => onOpen(answer.request_id)}>
              {answer.question}
              <Icon name="arrow" size={14} />
            </button>
          ))}
        </div>
      )}
      <form
        className="biz-composer"
        onSubmit={(event) => {
          event.preventDefault();
          onSend(value);
        }}
      >
        <textarea
          ref={field}
          rows={1}
          value={value}
          placeholder="Ask about sales, stock, returns or customers…"
          aria-label="Your question"
          onChange={(event) => onChange(event.target.value)}
          onKeyDown={onKeyDown}
        />
        <button type="submit" disabled={sending || value.trim().length < 3} aria-label="Send">
          {sending ? <span className="spinner" /> : <Icon name="send" />}
        </button>
      </form>
      <div className="biz-composer-note">A data engineer checks every new request before it runs.</div>
    </div>
  );
}
