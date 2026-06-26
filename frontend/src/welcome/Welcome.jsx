import Icon from "../components/Icons.jsx";
import "./welcome.css";

const ROLES = [
  {
    path: "/business",
    tone: "tone-business",
    icon: "spark",
    title: "Business user",
    text: "Ask a question in plain English and watch the answer arrive.",
    points: ["No code, no SQL", "See each step of your request", "Live numbers and tables"],
  },
  {
    path: "/engineer",
    tone: "tone-engineer",
    icon: "review",
    title: "Data engineer",
    text: "Check what the AI wrote, then deploy it and watch it run.",
    points: ["Review and edit pipelines", "One-click deploy with a live log", "Monitor running jobs"],
  },
];

export default function Welcome({ navigate }) {
  return (
    <main className="welcome">
      <div className="welcome-inner">
        <span className="welcome-mark">
          <Icon name="pulse" size={26} />
        </span>
        <h1>AskFlow</h1>
        <p className="welcome-lead">Who are you today?</p>
        <div className="welcome-cards">
          {ROLES.map((role) => (
            <button
              key={role.path}
              className={`welcome-card ${role.tone}`}
              onClick={() => navigate(role.path)}
            >
              <span className="welcome-icon">
                <Icon name={role.icon} size={24} />
              </span>
              <span className="welcome-title">{role.title}</span>
              <span className="welcome-text">{role.text}</span>
              <span className="welcome-points">
                {role.points.map((point) => (
                  <span key={point}>
                    <Icon name="check" size={14} /> {point}
                  </span>
                ))}
              </span>
              <span className="welcome-go">
                Open <Icon name="arrow" size={16} />
              </span>
            </button>
          ))}
        </div>
      </div>
    </main>
  );
}
