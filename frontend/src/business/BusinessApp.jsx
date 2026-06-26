import { useState } from "react";
import Icon from "../components/Icons.jsx";
import { api } from "../lib/api.js";
import { timeAgo } from "../lib/format.js";
import { usePoll, useToast, userFor } from "../lib/hooks.js";
import Composer from "./Composer.jsx";
import Conversation from "./Conversation.jsx";
import Landing from "./Landing.jsx";
import Library from "./Library.jsx";
import { looksAnswered, useStoredSet } from "./memory.js";
import "./business.css";

const STATUS = {
  generating: ["busy", "Building"],
  validating: ["busy", "Checking"],
  pending_review: ["waiting", "With engineer"],
  approved: ["busy", "Connecting"],
  deploying: ["busy", "Connecting"],
  live: ["live", "Live"],
  rejected: ["problem", "Sent back"],
  failed: ["problem", "Not built"],
  stopped: ["problem", "Stopped"],
};

export default function BusinessApp({ requestId, navigate }) {
  const user = userFor("business");
  const [toast, showToast] = useToast();
  const [draft, setDraft] = useState("");
  const [sending, setSending] = useState(false);
  const [menuOpen, setMenuOpen] = useState(false);
  const [confirmId, setConfirmId] = useState(null);
  const history = usePoll(() => api.history(user.name), { every: 5000, key: user.name });
  const items = history.data?.requests ?? [];
  const library = usePoll(api.library, { every: 8000, key: "library" });
  const answered = library.data?.answers ?? [];
  const [seen, markSeen] = useStoredSet("pulse.seen");
  const [pinned, setPinned] = useStoredSet("pulse.pinned");
  const inLibrary = requestId === "library";

  function open(path) {
    setMenuOpen(false);
    navigate(path);
  }

  async function ask(question) {
    const text = question.trim();
    if (text.length < 3 || sending) return;
    setSending(true);
    try {
      const { request_id: id } = await api.ask(text, user);
      setDraft("");
      open(`/business/${id}`);
      history.refresh();
    } catch (error) {
      showToast(`Your question was not sent: ${error.message}`, "bad");
    } finally {
      setSending(false);
    }
  }

  async function remove(id) {
    if (confirmId !== id) {
      setConfirmId(id);
      return;
    }
    setConfirmId(null);
    try {
      await api.remove(id);
      if (id === requestId) navigate("/business");
      history.refresh();
    } catch (error) {
      showToast(`Could not remove it: ${error.message}`, "bad");
    }
  }

  return (
    <div className="biz">
      <aside className={`biz-side ${menuOpen ? "open" : ""}`}>
        <button className="biz-brand" onClick={() => open("/business")}>
          <span className="biz-mark">
            <Icon name="pulse" size={18} />
          </span>
          <span>
            Ask<b>Flow</b>
          </span>
        </button>
        <button className="biz-new" onClick={() => open("/business")}>
          <Icon name="plus" size={16} /> New question
        </button>
        <button
          className={`biz-nav ${inLibrary ? "active" : ""}`}
          onClick={() => open("/business/library")}
        >
          <Icon name="book" size={16} /> Answers library
          {answered.length > 0 && <em>{answered.length}</em>}
        </button>

        <div className="biz-side-label">Your questions</div>
        <ul className="biz-history">
          {items.length === 0 && <li className="biz-none">Nothing yet. Ask your first question.</li>}
          {items.map((item) => {
            const [tone, label] = STATUS[item.status] ?? ["busy", item.status];
            const active = item.request_id === requestId;
            return (
              <li
                key={item.request_id}
                className={active ? "active" : ""}
                onMouseLeave={() => setConfirmId(null)}
              >
                <button className="biz-item" onClick={() => open(`/business/${item.request_id}`)}>
                  <span className="biz-item-q">{item.question}</span>
                  <span className={`biz-item-meta ${tone}`}>
                    <i /> {label} · {timeAgo(item.minutes_ago)}
                    {item.status === "live" && !seen.has(item.request_id) && <em>New</em>}
                  </span>
                </button>
                <button
                  className={`biz-delete ${confirmId === item.request_id ? "confirm" : ""}`}
                  onClick={() => remove(item.request_id)}
                  title="Remove from history (a live pipeline keeps running)"
                  aria-label="Remove from history"
                >
                  {confirmId === item.request_id ? "Remove?" : <Icon name="trash" size={15} />}
                </button>
              </li>
            );
          })}
        </ul>

        <div className="biz-user">
          <span className="biz-avatar">{user.name[0]}</span>
          <span className="biz-user-name">
            <b>{user.name}</b>
            <small>{user.role}</small>
          </span>
          <button className="biz-switch" onClick={() => open("/")} title="Switch role">
            <Icon name="switch" size={16} />
          </button>
        </div>
      </aside>
      {menuOpen && <button className="biz-scrim" aria-label="Close menu" onClick={() => setMenuOpen(false)} />}

      <main className="biz-main">
        <button className="biz-menu" onClick={() => setMenuOpen(true)} aria-label="Open menu">
          <Icon name="menu" />
        </button>
        <div className="biz-scroll">
          {inLibrary ? (
            <Library
              library={library}
              pinned={pinned}
              onPin={setPinned}
              onOpen={(id) => open(`/business/${id}`)}
            />
          ) : requestId ? (
            <Conversation key={requestId} id={requestId} onAskAgain={setDraft} onLive={markSeen} />
          ) : (
            <Landing user={user} onPick={ask} />
          )}
        </div>
        <Composer
          value={draft}
          onChange={setDraft}
          onSend={ask}
          sending={sending}
          answered={looksAnswered(draft, answered)}
          onOpen={(id) => {
            setDraft("");
            open(`/business/${id}`);
          }}
        />
      </main>

      {toast && <div className={`biz-toast ${toast.tone}`}>{toast.message}</div>}
    </div>
  );
}
