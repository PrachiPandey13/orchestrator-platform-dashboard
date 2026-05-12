import { Link, NavLink, Outlet, useNavigate } from "react-router-dom";
import { clearToken, getToken } from "../api/client";

const linkClass = ({ isActive }: { isActive: boolean }) =>
  `rounded px-3 py-1.5 text-sm ${isActive ? "bg-slate-800 text-white" : "text-slate-400 hover:text-white"}`;

export function Layout() {
  const nav = useNavigate();
  const authed = !!getToken();

  return (
    <div className="min-h-screen flex flex-col">
      <header className="border-b border-slate-800 bg-slate-900/80 backdrop-blur">
        <div className="mx-auto flex max-w-6xl items-center justify-between gap-4 px-4 py-3">
          <Link to="/" className="font-semibold tracking-tight text-slate-100">
            Orchestrator
          </Link>
          <nav className="flex flex-wrap items-center gap-1">
            {authed ? (
              <>
                <NavLink to="/" end className={linkClass}>
                  Overview
                </NavLink>
                <NavLink to="/workflows" className={linkClass}>
                  Workflows
                </NavLink>
                <NavLink to="/workflows/new" className={linkClass}>
                  New workflow
                </NavLink>
                <NavLink to="/workers/health" className={linkClass}>
                  Workers
                </NavLink>
                <button
                  type="button"
                  className="ml-2 rounded px-3 py-1.5 text-sm text-slate-400 hover:bg-slate-800 hover:text-white"
                  onClick={() => {
                    clearToken();
                    nav("/login", { replace: true });
                  }}
                >
                  Log out
                </button>
              </>
            ) : (
              <NavLink to="/login" className={linkClass}>
                Sign in
              </NavLink>
            )}
          </nav>
        </div>
      </header>
      <main className="mx-auto w-full max-w-6xl flex-1 px-4 py-6">
        <Outlet />
      </main>
    </div>
  );
}
