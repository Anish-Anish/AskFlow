// Small line icons, drawn here so no icon package is needed.
const PATHS = {
  pulse: "M3 12h4l3-8 4 16 3-8h4",
  plus: "M12 5v14M5 12h14",
  send: "M5 12h13M13 6l6 6-6 6",
  trash: "M4 7h16M10 11v6M14 11v6M5 7l1 13h12l1-13M9 7V4h6v3",
  check: "M5 13l4 4L19 7",
  x: "M6 6l12 12M18 6L6 18",
  clock: "M12 7v5l3 2M12 21a9 9 0 100-18 9 9 0 000 18z",
  chart: "M4 20V10M10 20V4M16 20v-7M22 20H2",
  alert: "M12 9v4M12 17h.01M10.3 4.3L2.6 18a2 2 0 001.7 3h15.4a2 2 0 001.7-3L13.7 4.3a2 2 0 00-3.4 0z",
  box: "M21 8l-9-5-9 5v8l9 5 9-5V8zM3 8l9 5 9-5M12 13v8",
  users: "M16 21v-2a4 4 0 00-4-4H6a4 4 0 00-4 4v2M9 11a4 4 0 100-8 4 4 0 000 8zM22 21v-2a4 4 0 00-3-3.9M16 3.1a4 4 0 010 7.8",
  store: "M3 9l1.5-5h15L21 9M3 9v2a3 3 0 006 0 3 3 0 006 0 3 3 0 006 0V9M3 9h18M5 14v7h14v-7",
  review: "M9 11l3 3 8-8M20 12v7a2 2 0 01-2 2H6a2 2 0 01-2-2V5a2 2 0 012-2h9",
  rocket: "M5 15c-1.5 1.3-2 5-2 5s3.7-.5 5-2M9 12a22 22 0 018-9 4 4 0 014 4 22 22 0 01-9 8l-3-3zM9 12H5l3-5h4M12 15v4l5-3v-4",
  activity: "M22 12h-4l-3 9L9 3l-3 9H2",
  refresh: "M23 4v6h-6M1 20v-6h6M3.5 9a9 9 0 0114.8-3.4L23 10M1 14l4.7 4.4A9 9 0 0020.5 15",
  switch: "M17 3l4 4-4 4M3 7h18M7 21l-4-4 4-4M21 17H3",
  code: "M16 18l6-6-6-6M8 6l-6 6 6 6",
  book: "M4 19.5A2.5 2.5 0 016.5 17H20V3H6.5A2.5 2.5 0 004 5.500v14zM4 19.5A2.5 2.5 0 006.500 22H20v-5",
  search: "M11 19a8 8 0 100-16 8 8 0 000 16zM21 21l-4.3-4.3",
  star: "M12 3l2.800 5.700 6.200.9-4.500 4.400 1.100 6.200-5.600-2.900-5.600 2.900 1.100-6.200L3 9.600l6.200-.9L12 3z",
  menu: "M4 6h16M4 12h16M4 18h16",
  arrow: "M5 12h14M12 5l7 7-7 7",
  spark: "M12 3l1.9 5.8L20 11l-6.1 2.2L12 19l-1.9-5.8L4 11l6.1-2.2L12 3z",
};

export default function Icon({ name, size = 18, className = "" }) {
  return (
    <svg
      className={`icon ${className}`}
      width={size}
      height={size}
      viewBox="0 0 24 24"
      fill="none"
      stroke="currentColor"
      strokeWidth="1.9"
      strokeLinecap="round"
      strokeLinejoin="round"
      aria-hidden="true"
    >
      <path d={PATHS[name]} />
    </svg>
  );
}
