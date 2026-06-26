import Icon from "../components/Icons.jsx";

// Everything that helps decide whether the pipeline is right, beyond its YAML.
export default function Checks({ data, busy, onUseExisting }) {
  return (
    <>
      {data.similar.map((other) => (
        <div key={other.request_id} className="eng-card eng-similar">
          <h3>A similar pipeline is already running</h3>
          <p>
            <code>{other.pipeline_name}</code> · asked as “{other.question}” · approved by{" "}
            {other.approved_by || "—"}
          </p>
          <div className="eng-diff">
            <div>
              <b>Only in this request</b>
              {other.only_here.map((line) => (
                <span key={line}>{line}</span>
              ))}
              {other.only_here.length === 0 && <span>Nothing</span>}
            </div>
            <div>
              <b>Only in the running one</b>
              {other.only_there.map((line) => (
                <span key={line}>{line}</span>
              ))}
              {other.only_there.length === 0 && <span>Nothing</span>}
            </div>
          </div>
          <button className="eng-btn ghost" disabled={busy} onClick={() => onUseExisting(other.request_id)}>
            Use the running answer
          </button>
        </div>
      ))}

      <div className="eng-card eng-review-checks">
        <h3>What this pipeline does</h3>
        <ol>
          {data.summary.map((line) => (
            <li key={line}>{line}</li>
          ))}
        </ol>

        <h3>Does it match the question?</h3>
        {data.question_checks.length === 0 && (
          <p className="eng-quiet">The question has no numbers or time period to compare.</p>
        )}
        <ul className="eng-match">
          {data.question_checks.map((check) => (
            <li key={check.text} className={check.ok ? "good" : "warn"}>
              <Icon name={check.ok ? "check" : "alert"} size={14} /> {check.text}
            </li>
          ))}
          {data.warnings.map((warning) => (
            <li key={warning} className="warn">
              <Icon name="alert" size={14} /> {warning}
            </li>
          ))}
        </ul>

        <h3>Tables and columns (highlighted ones are used)</h3>
        {data.tables.map((table) => (
          <div key={table.name} className="eng-table-use">
            <code>{table.name}</code>
            <div>
              {table.columns.map((column) => (
                <span key={column.name} className={column.used ? "used" : ""} title={column.type}>
                  {column.name}
                </span>
              ))}
              {table.columns.length === 0 && <span>columns not available</span>}
            </div>
          </div>
        ))}
      </div>
    </>
  );
}
