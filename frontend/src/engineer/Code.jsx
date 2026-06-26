import { useRef } from "react";

const SQL_WORDS =
  "SET|CREATE|TEMPORARY|TABLE|VIEW|AS|SELECT|FROM|WHERE|GROUP|BY|INSERT|INTO|WITH|PRIMARY|KEY|NOT|ENFORCED|WATERMARK|FOR|INTERVAL|JOIN|ON|LEFT|INNER|AND|OR|EXECUTE|STATEMENT|BEGIN|END|TUMBLE|HOP|SESSION|DESCRIPTOR|COUNT|SUM|AVG|MIN|MAX|CASE|WHEN|THEN|EXISTS|DISTINCT|ORDER|OVER|PARTITION";
const SQL_TOKEN = new RegExp(`('(?:[^']|'')*'|\`[^\`]*\`|\\b(?:${SQL_WORDS})\\b)`, "g");

function sqlParts(line) {
  return line.split(SQL_TOKEN).map((text) => {
    if (text.startsWith("'")) return ["string", text];
    if (text.startsWith("`")) return ["name", text];
    if (new RegExp(`^(?:${SQL_WORDS})$`).test(text)) return ["key", text];
    return ["", text];
  });
}

function valuePart(value) {
  if (/^(["']).*\1$/.test(value)) return ["string", value];
  if (/^(-?\d+(\.\d+)?|true|false|null)$/i.test(value)) return ["number", value];
  return ["value", value];
}

function yamlParts(line) {
  if (/^\s*#/.test(line)) return [["comment", line]];
  const pair = line.match(/^(\s*(?:- )?)([\w.$-]+)(:)(\s*)(.*)$/);
  if (pair) {
    const [, indent, key, colon, space, value] = pair;
    return [["", indent], ["key", key], ["punct", colon], ["", space], valuePart(value)];
  }
  const item = line.match(/^(\s*- )(.*)$/);
  if (item) return [["", item[1]], valuePart(item[2])];
  return [["", line]];
}

// The database password is part of the SQL; keep it off the screen.
const hidePassword = (code) => code.replace(/('password' = )'[^']*'/g, "$1'••••••'");

export function CodeView({ code, language }) {
  const parts = language === "sql" ? sqlParts : yamlParts;
  const lines = (language === "sql" ? hidePassword(code || "") : code || "").split("\n");
  return (
    <pre className="eng-code">
      {lines.map((line, index) => (
        <div key={index}>
          <i>{index + 1}</i>
          <code>
            {parts(line).map(([kind, text], position) => (
              <span key={position} className={kind}>
                {text}
              </span>
            ))}
          </code>
        </div>
      ))}
    </pre>
  );
}

export function CodeEditor({ value, onChange }) {
  const gutter = useRef(null);
  const count = value.split("\n").length;

  function onKeyDown(event) {
    if (event.key !== "Tab") return;
    event.preventDefault();
    const { selectionStart: start, selectionEnd: end } = event.target;
    onChange(`${value.slice(0, start)}  ${value.slice(end)}`);
    const box = event.target;
    requestAnimationFrame(() => box.setSelectionRange(start + 2, start + 2));
  }

  return (
    <div className="eng-editor">
      <div className="eng-gutter" ref={gutter} aria-hidden="true">
        {Array.from({ length: count }, (_, index) => (
          <i key={index}>{index + 1}</i>
        ))}
      </div>
      <textarea
        value={value}
        spellCheck="false"
        wrap="off"
        aria-label="Pipeline YAML"
        onChange={(event) => onChange(event.target.value)}
        onKeyDown={onKeyDown}
        onScroll={(event) => {
          gutter.current.scrollTop = event.target.scrollTop;
        }}
      />
    </div>
  );
}
