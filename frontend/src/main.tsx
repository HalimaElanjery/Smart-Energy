import { lazy, Suspense, useState } from "react";
import { createRoot } from "react-dom/client";
import { BrowserRouter, Navigate, Route, Routes } from "react-router-dom";
import type { Source } from "./api";
import { Layout } from "./components/layout";
import { State } from "./components/ui";
import "./styles.css";

const Overview = lazy(() => import("./pages/Overview").then(m => ({ default: m.Overview })));
const Consumption = lazy(() => import("./pages/Consumption").then(m => ({ default: m.Consumption })));
const Tariffs = lazy(() => import("./pages/Tariffs").then(m => ({ default: m.Tariffs })));
const Peaks = lazy(() => import("./pages/Peaks").then(m => ({ default: m.Peaks })));
const Households = lazy(() => import("./pages/Households").then(m => ({ default: m.Households })));
const page = (content: React.ReactNode) => <Suspense fallback={<State loading retry={() => window.location.reload()}/>}>{content}</Suspense>;

function App() {
  const [source, setSource] = useState<Source>("batch");
  return <BrowserRouter><Routes>
    <Route element={<Layout source={source} setSource={setSource}/>}>
      <Route index element={page(<Overview key={source} source={source}/>)}/>
      <Route path="daily" element={page(<Consumption key={source + "daily"} source={source} mode="daily"/>)}/>
      <Route path="monthly" element={page(<Consumption key={source + "monthly"} source={source} mode="monthly"/>)}/>
      <Route path="tariffs" element={page(<Tariffs key={source} source={source}/>)}/>
      <Route path="peaks" element={page(<Peaks key={source} source={source}/>)}/>
      <Route path="households" element={page(<Households key={source} source={source}/>)}/>
      <Route path="*" element={<Navigate to="/" replace/>}/>
    </Route>
  </Routes></BrowserRouter>;
}

createRoot(document.getElementById("root")!).render(<App/>);
