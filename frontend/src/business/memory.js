import { useCallback, useState } from "react";

// What this browser remembers for the business user: opened answers and pinned ones.
function read(key) {
  try {
    return new Set(JSON.parse(localStorage.getItem(key) || "[]"));
  } catch {
    return new Set();
  }
}

export function useStoredSet(key) {
  const [items, setItems] = useState(() => read(key));
  const change = useCallback(
    (value, keep) => {
      setItems((old) => {
        if (old.has(value) === keep) return old;
        const next = new Set(old);
        if (keep) next.add(value);
        else next.delete(value);
        localStorage.setItem(key, JSON.stringify([...next]));
        return next;
      });
    },
    [key],
  );
  return [items, change];
}

const SMALL = new Set(
  "a an the of in on for to is are and or me my when any what which show by per with how many".split(" "),
);
const words = (text) =>
  new Set(
    (text.toLowerCase().match(/[a-z0-9]+/g) || [])
      .filter((word) => !SMALL.has(word))
      .map((word) => (word.length > 3 ? word.replace(/s$/, "") : word)),
  );

// Approved answers whose question looks like what is being typed. Only a hint:
// the server decides what is really the same.
export function looksAnswered(draft, answers) {
  const typed = words(draft);
  if (typed.size < 2) return [];
  return answers
    .map((answer) => {
      const theirs = words(answer.question);
      const shared = [...typed].filter((word) => theirs.has(word)).length;
      return { answer, score: shared / Math.max(1, Math.min(typed.size, theirs.size)) };
    })
    .filter((item) => item.score >= 0.6)
    .sort((a, b) => b.score - a.score)
    .slice(0, 2)
    .map((item) => item.answer);
}
