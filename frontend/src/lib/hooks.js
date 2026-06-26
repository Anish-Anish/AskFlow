import { useCallback, useEffect, useRef, useState } from "react";

// The address bar decides which screen is shown.
export function useRoute() {
  const [path, setPath] = useState(window.location.pathname);
  useEffect(() => {
    const onBack = () => setPath(window.location.pathname);
    window.addEventListener("popstate", onBack);
    return () => window.removeEventListener("popstate", onBack);
  }, []);
  const navigate = useCallback((to) => {
    window.history.pushState({}, "", to);
    setPath(to);
    window.scrollTo(0, 0);
  }, []);
  return { path, navigate };
}

// Call the server now, then again every `every` ms (never two calls at once).
export function usePoll(load, { every = 0, key = "", enabled = true } = {}) {
  const [state, setState] = useState({ data: null, error: null, loading: enabled, key });
  const loader = useRef(load);
  loader.current = load;
  const [tick, setTick] = useState(0);

  useEffect(() => {
    if (!enabled) return undefined;
    let stopped = false;
    let timer;
    const run = async () => {
      try {
        const data = await loader.current();
        if (!stopped) setState({ data, error: null, loading: false, key });
      } catch (error) {
        if (!stopped)
          setState((old) => ({
            data: old.key === key ? old.data : null,
            error,
            loading: false,
            key,
          }));
      }
      if (!stopped && every) timer = setTimeout(run, every);
    };
    run();
    return () => {
      stopped = true;
      clearTimeout(timer);
    };
  }, [every, key, enabled, tick]);

  const current = state.key === key;
  return {
    data: current ? state.data : null,
    error: current ? state.error : null,
    loading: current ? state.loading : true,
    refresh: useCallback(() => setTick((value) => value + 1), []),
  };
}

// one example person for each side; there is no sign-in
const USERS = {
  business: { name: "Priya", role: "CEO" },
  engineer: { name: "Arjun", role: "Data Engineer" },
};

export const userFor = (persona) => USERS[persona];

export function useToast() {
  const [toast, setToast] = useState(null);
  const timer = useRef();
  const show = useCallback((message, tone = "info") => {
    clearTimeout(timer.current);
    setToast({ message, tone });
    timer.current = setTimeout(() => setToast(null), 3800);
  }, []);
  return [toast, show];
}
