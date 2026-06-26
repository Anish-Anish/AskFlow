import Icon from "../components/Icons.jsx";
import { api } from "../lib/api.js";
import { greeting } from "../lib/format.js";
import { usePoll } from "../lib/hooks.js";

const LOOKS = [
  [/categor|gmv|channel|sales/i, "chart", "violet"],
  [/return/i, "refresh", "rose"],
  [/inventory|stock/i, "box", "amber"],
  [/customer|platinum/i, "users", "teal"],
];

function lookFor(label) {
  const match = LOOKS.find(([pattern]) => pattern.test(label));
  return match ? [match[1], match[2]] : ["spark", "violet"];
}

export default function Landing({ user, onPick }) {
  const suggestions = usePoll(api.suggestions, { key: "suggestions" });

  return (
    <section className="biz-landing rise">
      <span className="biz-hero-mark">
        <Icon name="spark" size={26} />
      </span>
      <h1>
        {greeting()}, <em>{user.name}</em>
      </h1>
      <p>What would you like to know about your stores today?</p>

      {suggestions.error && (
        <div className="biz-note bad">The server is not reachable. Start it, then reload this page.</div>
      )}

      <div className="biz-suggestions">
        {(suggestions.data?.suggestions ?? []).map((item) => {
          const [icon, tone] = lookFor(item.label);
          return (
            <button key={item.label} className="biz-suggestion" onClick={() => onPick(item.question)}>
              <span className={`biz-suggestion-icon ${tone}`}>
                <Icon name={icon} />
              </span>
              <b>{item.label}</b>
              <span>{item.question}</span>
            </button>
          );
        })}
      </div>
    </section>
  );
}
