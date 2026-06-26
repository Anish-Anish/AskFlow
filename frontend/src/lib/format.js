export function timeAgo(minutes) {
  if (!minutes) return "just now";
  if (minutes < 60) return `${minutes} min ago`;
  const hours = Math.floor(minutes / 60);
  if (hours < 24) return hours === 1 ? "1 hour ago" : `${hours} hours ago`;
  const days = Math.floor(hours / 24);
  return days === 1 ? "yesterday" : `${days} days ago`;
}

// "low_stock_skus" -> "Low stock skus"
export function prettyName(name) {
  const text = String(name).replace(/_/g, " ").toLowerCase();
  return text.charAt(0).toUpperCase() + text.slice(1);
}

const DATE_TIME = /^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}/;

export function cell(value) {
  if (value === null || value === undefined || value === "") return "—";
  if (typeof value === "number")
    return value.toLocaleString("en-IN", { maximumFractionDigits: 2 });
  const text = String(value);
  if (DATE_TIME.test(text)) {
    const date = new Date(text.replace(" ", "T"));
    if (!Number.isNaN(date.getTime()))
      return date.toLocaleString("en-GB", {
        day: "numeric",
        month: "short",
        hour: "2-digit",
        minute: "2-digit",
      });
  }
  return text;
}

export function greeting(now = new Date()) {
  const hour = now.getHours();
  if (hour < 12) return "Good morning";
  if (hour < 17) return "Good afternoon";
  return "Good evening";
}
