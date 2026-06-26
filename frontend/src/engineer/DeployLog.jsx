import Icon from "../components/Icons.jsx";

// The four things the deployment agent does, in order.
const PLAN = [
  ["commit_to_github", "Save the pipeline to GitHub"],
  ["create_result_table", "Create the results table"],
  ["start_schedule", "Start the schedule"],
  ["notify_requester", "Tell the business user on Slack"],
];

export default function DeployLog({ steps, state }) {
  const byName = Object.fromEntries(steps.map((step) => [step.name, step]));
  const next = PLAN.findIndex(([name]) => !byName[name]);

  return (
    <div className="eng-card eng-deploy rise">
      <h3>Deployment</h3>
      <ol>
        {PLAN.map(([name, label], index) => {
          const step = byName[name];
          let status = step?.status ?? "waiting";
          if (!step && state === "running" && index === next) status = "running";
          return (
            <li key={name} className={status}>
              <span>
                {status === "done" && <Icon name="check" size={13} />}
                {status === "failed" && <Icon name="x" size={13} />}
                {status === "running" && <span className="spinner" />}
                {status === "waiting" && index + 1}
              </span>
              <div>
                <b>{label}</b>
                {step?.detail && <small>{step.detail}</small>}
              </div>
            </li>
          );
        })}
      </ol>
      {state === "done" && <p className="good">The pipeline is live.</p>}
      {state === "failed" && <p className="bad">Deployment stopped. Nothing after the failed step was run.</p>}
    </div>
  );
}
