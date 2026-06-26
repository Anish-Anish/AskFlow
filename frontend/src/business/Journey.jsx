import Icon from "../components/Icons.jsx";

// The server sends the six steps and the state of each one.
export default function Journey({ steps }) {
  return (
    <ol className="biz-journey">
      {steps.map((step, index) => (
        <li key={step.label} className={step.state}>
          <span className="biz-journey-dot">
            {step.state === "done" && <Icon name="check" size={13} />}
            {step.state === "rejected" && <Icon name="x" size={13} />}
            {(step.state === "active" || step.state === "waiting") && index + 1}
          </span>
          <span className="biz-journey-label">{step.label}</span>
        </li>
      ))}
    </ol>
  );
}
