import { Navigate, Route, Routes } from "react-router-dom";
import { Layout } from "./components/Layout";
import { ProtectedRoute } from "./components/ProtectedRoute";
import { CreateWorkflowPage } from "./pages/CreateWorkflowPage";
import { DashboardPage } from "./pages/DashboardPage";
import { LoginPage } from "./pages/LoginPage";
import { WorkerHealthPage } from "./pages/WorkerHealthPage";
import { WorkflowExecutionPage } from "./pages/WorkflowExecutionPage";
import { WorkflowsPage } from "./pages/WorkflowsPage";

export function App() {
  return (
    <Routes>
      <Route path="/login" element={<LoginPage />} />
      <Route element={<Layout />}>
        <Route element={<ProtectedRoute />}>
          <Route index element={<DashboardPage />} />
          <Route path="workflows" element={<WorkflowsPage />} />
          <Route path="workflows/new" element={<CreateWorkflowPage />} />
          <Route
            path="workflows/:workflowId/executions/:executionId"
            element={<WorkflowExecutionPage />}
          />
          <Route path="workers/health" element={<WorkerHealthPage />} />
          <Route path="*" element={<Navigate to="/" replace />} />
        </Route>
      </Route>
    </Routes>
  );
}
