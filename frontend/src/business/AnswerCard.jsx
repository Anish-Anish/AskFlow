import Icon from "../components/Icons.jsx";
import { cell, prettyName } from "../lib/format.js";

export default function AnswerCard({ answer }) {
  const numeric = answer.columns.map((_, column) =>
    answer.rows.some((row) => typeof row[column] === "number"),
  );

  return (
    <article className="biz-answer rise">
      <header>
        <div>
          <h2>{answer.title}</h2>
          <p>{answer.subtitle}</p>
        </div>
        <div className="biz-chips">
          {answer.reviewed_by && (
            <span className="biz-chip">
              <Icon name="check" size={13} /> Approved by {answer.reviewed_by}
            </span>
          )}
          {answer.is_live && (
            <span className="biz-chip live">
              <i className="live-dot" /> Live
            </span>
          )}
        </div>
      </header>

      {answer.kpis.length > 0 && (
        <dl className="biz-kpis">
          {answer.kpis.map((kpi) => (
            <div key={kpi.label}>
              <dt>{kpi.label}</dt>
              <dd>{kpi.value}</dd>
              {kpi.delta && <span className={kpi.direction}>{kpi.delta}</span>}
            </div>
          ))}
        </dl>
      )}

      {answer.rows.length > 0 && (
        <div className="biz-table-wrap">
          <table>
            <thead>
              <tr>
                {answer.columns.map((column, index) => (
                  <th key={column} className={numeric[index] ? "num" : ""}>
                    {prettyName(column)}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {answer.rows.map((row, rowIndex) => (
                <tr key={rowIndex}>
                  {row.map((value, index) => (
                    <td key={index} className={numeric[index] ? "num" : ""}>
                      {cell(value)}
                    </td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}

      {answer.message && <div className="biz-answer-note">{answer.message}</div>}
    </article>
  );
}
