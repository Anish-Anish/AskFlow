import { useState } from "react";
import Icon from "../components/Icons.jsx";
import { api } from "../lib/api.js";
import { usePoll, useToast, userFor } from "../lib/hooks.js";
import DeployedPage from "./DeployedPage.jsx";
import MonitorPage from "./MonitorPage.jsx";
import ReviewPage from "./ReviewPage.jsx";
import "./engineer.css";

const PAGES = {
  review: { icon: "review", label: "Review", sub: "Check what the AI wrote before it runs" },
  deployed: { icon: "rocket", label: "Deployed", sub: "Pipelines that are running now" },
  monitor: { icon: "activity", label: "Monitor", sub: "Each pipeline's last run, and changes in the store" },
};

export default function EngineerApp({ page, navigate }) {
  const current = PAGES[page] ? page : "review";
  const user = userFor("engineer");
  const [toast, showToast] = useToast();
  const queue = usePoll(api.queue, { every: 4000, key: "queue" });
  const waiting = queue.data?.total_pending ?? 0;

  return (
    <div className="eng">
      <nav className="eng-nav">
        <div className="eng-brand">
          <span className="eng-mark">
            <Icon name="pulse" size={18} />
          </span>
          <span>
            AskFlow <b>Console</b>
          </span>
        </div>
        {Object.entries(PAGES).map(([key, item]) => (
          <button
            key={key}
            className={`eng-link ${current === key ? "active" : ""}`}
            onClick={() => navigate(key === "review" ? "/engineer" : `/engineer/${key}`)}
          >
            <Icon name={item.icon} />
            <span>{item.label}</span>
            {key === "review" && waiting > 0 && <em>{waiting}</em>}
          </button>
        ))}
        <div className="eng-user">
          <span className="eng-avatar">{user.name[0]}</span>
          <span className="eng-user-name">
            <b>{user.name}</b>
            <small>{user.role}</small>
          </span>
          <button onClick={() => navigate("/")} title="Switch role">
            <Icon name="switch" size={16} />
          </button>
        </div>
      </nav>

      <div className="eng-body">
        <header className="eng-top">
          <div>
            <h1>{PAGES[current].label}</h1>
            <p>{PAGES[current].sub}</p>
          </div>
          <Health />
        </header>

        {current === "review" && <ReviewPage queue={queue} user={user} showToast={showToast} />}
        {current === "deployed" && <DeployedPage user={user} showToast={showToast} />}
        {current === "monitor" && <MonitorPage />}
      </div>

      {toast && <div className={`eng-toast ${toast.tone}`}>{toast.message}</div>}
    </div>
  );
}

// Which servers answer. The first check can take a few seconds.
function Health() {
  const [open, setOpen] = useState(false);
  const platform = usePoll(api.platform, { every: 30000, key: "platform" });
  const mcp = usePoll(api.mcp, { key: "mcp", enabled: open });

  const services = platform.data?.services ?? [];
  const used = services.filter((service) => service.set_up); // Slack and GitHub are optional
  const up = services.filter((service) => service.connected).length;
  const allUp = used.length > 0 && up === used.length;
  let summary = "Checking services…";
  if (platform.error) summary = "Server not reachable";
  else if (platform.data) summary = `${up} of ${used.length} services up`;

  return (
    <div className="eng-health">
      <button onClick={() => setOpen(!open)} aria-expanded={open}>
        <i className={platform.error ? "down" : allUp ? "up" : "partial"} />
        {summary}
      </button>
      {open && (
        <div className="eng-popover rise">
          <h3>Services</h3>
          <ul>
            {services.map((service) => (
              <li key={service.name}>
                <i className={service.connected ? "up" : service.set_up ? "down" : ""} />
                <span>
                  {service.name}
                  <small>{service.detail}</small>
                </span>
                <small>{service.connected ? "Up" : service.set_up ? "Down" : "Not set up"}</small>
              </li>
            ))}
          </ul>
          <h3>Agent tool servers (MCP)</h3>
          {!mcp.data && <p>Checking…</p>}
          <ul>
            {(mcp.data?.tools ?? []).map((server) => (
              <li key={server.name}>
                <i className={server.status === "connected" ? "up" : "down"} />
                <span>{server.name}</span>
                <small>
                  {server.status === "connected"
                    ? `${server.tool_count} tool${server.tool_count === 1 ? "" : "s"}`
                    : server.status}
                </small>
              </li>
            ))}
          </ul>
        </div>
      )}
    </div>
  );
}
