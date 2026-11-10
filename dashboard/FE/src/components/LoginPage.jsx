import React, { useState } from 'react';
import logo from '../assets/logo.png';

const VALID_USERNAME = 'admin';
const VALID_PASSWORD = 'admin';

export default function LoginPage({ onLogin }) {
  const [username, setUsername] = useState('');
  const [password, setPassword] = useState('');
  const [error, setError] = useState('');

  const handleSubmit = (e) => {
    e.preventDefault();
    if (username === VALID_USERNAME && password === VALID_PASSWORD) {
      onLogin();
    } else {
      setError('Sai tên đăng nhập hoặc mật khẩu');
    }
  };

  return (
    <div className="min-h-screen flex items-center justify-center bg-figma-surfaceSoft px-4">
      <form
        onSubmit={handleSubmit}
        className="w-full max-w-sm bg-figma-canvas border border-figma-hairline rounded-lg shadow-elev-2 p-8 space-y-5"
      >
        <div className="flex flex-col items-center gap-3">
          <img src={logo} alt="Logo" className="h-12 w-auto" />
          <h1 className="text-card-title text-figma-ink">Đăng nhập</h1>
        </div>

        <div className="space-y-1.5">
          <label htmlFor="username" className="text-eyebrow text-figma-ink">Tên đăng nhập</label>
          <input
            id="username"
            type="text"
            autoComplete="username"
            autoFocus
            value={username}
            onChange={(e) => { setUsername(e.target.value); setError(''); }}
            className="w-full border border-figma-hairline rounded-md px-3 py-2 text-body focus:outline-none focus:border-figma-ink"
          />
        </div>

        <div className="space-y-1.5">
          <label htmlFor="password" className="text-eyebrow text-figma-ink">Mật khẩu</label>
          <input
            id="password"
            type="password"
            autoComplete="current-password"
            value={password}
            onChange={(e) => { setPassword(e.target.value); setError(''); }}
            className="w-full border border-figma-hairline rounded-md px-3 py-2 text-body focus:outline-none focus:border-figma-ink"
          />
        </div>

        {error && <p className="text-body-sm text-figma-accentMagenta">{error}</p>}

        <button
          type="submit"
          className="w-full bg-figma-primary text-figma-onPrimary rounded-pill py-2.5 text-body font-semibold hover:opacity-90 transition-opacity"
        >
          Đăng nhập
        </button>
      </form>
    </div>
  );
}
