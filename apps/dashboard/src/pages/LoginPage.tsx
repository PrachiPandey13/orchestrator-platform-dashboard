import { useEffect, useState } from "react";
import { useNavigate } from "react-router-dom";
import { apiFetch, getToken, setToken } from "../api/client";

export function LoginPage() {
  const nav = useNavigate();

  useEffect(() => {
    if (getToken()) {
      nav("/", { replace: true });
    }
  }, [nav]);
  const [email, setEmail] = useState("operator@local.test");
  const [password, setPassword] = useState("Minimum8chars!");
  const [name, setName] = useState("Operator");
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);

  async function doLogin() {
    setError(null);
    setLoading(true);
    try {
      const r = await apiFetch<{ token: string }>("/auth/login", {
        method: "POST",
        json: { email, password },
      });
      setToken(r.token);
      nav("/", { replace: true });
    } catch (e: unknown) {
      setError(e instanceof Error ? e.message : "Login failed");
    } finally {
      setLoading(false);
    }
  }

  async function doSignup() {
    setError(null);
    setLoading(true);
    try {
      const r = await apiFetch<{ token: string }>("/auth/signup", {
        method: "POST",
        json: { email, password, name },
      });
      setToken(r.token);
      nav("/", { replace: true });
    } catch (e: unknown) {
      const err = e as Error & { status?: number; body?: { error?: string } };
      if (err.status === 409) {
        try {
          const r = await apiFetch<{ token: string }>("/auth/login", {
            method: "POST",
            json: { email, password },
          });
          setToken(r.token);
          nav("/", { replace: true });
          return;
        } catch (e2: unknown) {
          setError(e2 instanceof Error ? e2.message : "Login failed");
        }
      } else {
        setError(err.body?.error ?? err.message);
      }
    } finally {
      setLoading(false);
    }
  }

  return (
    <div className="mx-auto max-w-md rounded-xl border border-slate-800 bg-slate-900/60 p-6 shadow-xl">
      <h1 className="text-lg font-semibold text-white">Operator sign-in</h1>
      <p className="mt-1 text-sm text-slate-400">JWT stored in localStorage. Same users as api-gateway.</p>
      <div className="mt-4 space-y-3">
        <label className="block text-xs font-medium uppercase tracking-wide text-slate-500">Email</label>
        <input
          className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-2 text-sm"
          value={email}
          onChange={(e) => setEmail(e.target.value)}
          autoComplete="username"
        />
        <label className="block text-xs font-medium uppercase tracking-wide text-slate-500">Password</label>
        <input
          type="password"
          className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-2 text-sm"
          value={password}
          onChange={(e) => setPassword(e.target.value)}
          autoComplete="current-password"
        />
        <label className="block text-xs font-medium uppercase tracking-wide text-slate-500">Name (signup only)</label>
        <input
          className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-2 text-sm"
          value={name}
          onChange={(e) => setName(e.target.value)}
        />
      </div>
      {error && <p className="mt-3 text-sm text-red-400">{error}</p>}
      <div className="mt-6 flex gap-2">
        <button
          type="button"
          disabled={loading}
          className="flex-1 rounded bg-sky-600 px-3 py-2 text-sm font-medium text-white hover:bg-sky-500 disabled:opacity-50"
          onClick={() => void doLogin()}
        >
          Log in
        </button>
        <button
          type="button"
          disabled={loading}
          className="flex-1 rounded border border-slate-600 px-3 py-2 text-sm text-slate-200 hover:bg-slate-800 disabled:opacity-50"
          onClick={() => void doSignup()}
        >
          Sign up
        </button>
      </div>
      <p className="mt-4 text-center text-xs text-slate-500">
        API: <code className="text-slate-400">{import.meta.env.VITE_API_BASE_URL ?? "http://localhost:3000"}</code>
      </p>
    </div>
  );
}
