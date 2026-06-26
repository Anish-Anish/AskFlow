import { useRoute } from "./lib/hooks.js";
import BusinessApp from "./business/BusinessApp.jsx";
import EngineerApp from "./engineer/EngineerApp.jsx";
import Welcome from "./welcome/Welcome.jsx";

// Two separate apps behind one address:
//   /business   ask questions, read live answers
//   /engineer   review, deploy and watch pipelines
export default function App() {
  const { path, navigate } = useRoute();
  const [section, page] = path.split("/").filter(Boolean);

  if (section === "business") return <BusinessApp requestId={page} navigate={navigate} />;
  if (section === "engineer") return <EngineerApp page={page || "review"} navigate={navigate} />;
  return <Welcome navigate={navigate} />;
}
