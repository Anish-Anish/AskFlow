import { useState } from "react";
import { api } from "../lib/api.js";
import { cell, prettyName } from "../lib/format.js";

// A few result rows from today's data, to check the answer before approving it.
export default function SampleRows({ id }) {
  const [state, setState] = useState({ status: "idle" });

  async function load() {
    setState({ status: "loading" });
    try {
      setState({ status: "ready", data: await api.preview(id) });
    } catch (error) {
      setState({ status: "error", message: error.message });
    }
  }

  const data = state.data;
  return (
    <div className="eng-card eng-sample">
      <div className="eng-sample-head">
        <h3>Sample result rows</h3>
        <button className="eng-btn ghost" onClick={load} disabled={state.status === "loading"}>
          {state.status === "loading" ? <span className="spinner" /> : null}
          {state.status === "ready" ? "Refresh" : "Show sample rows"}
        </button>
      </div>
      {state.status === "idle" && <p>Runs the pipeline's logic on your store data, read-only.</p>}
      {state.status === "error" && <p className="error">{state.message}</p>}
      {data && (
        <>
          <p>
            {data.note} {data.rows.length === 0 && "No rows match right now."}
          </p>
          {data.rows.length > 0 && (
            <div className="eng-sample-table">
              <table>
                <thead>
                  <tr>
                    {data.columns.map((column) => (
                      <th key={column}>{prettyName(column)}</th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {data.rows.map((row, index) => (
                    <tr key={index}>
                      {row.map((value, position) => (
                        <td key={position}>{cell(value)}</td>
                      ))}
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </>
      )}
    </div>
  );
}
