import React, { useState } from 'react';
import ReactDOM from 'react-dom/client';
import App from './App.jsx';
import LoginPage from './components/LoginPage.jsx';
import './index.css';

function Root() {
  const [loggedIn, setLoggedIn] = useState(() => sessionStorage.getItem('loggedIn') === '1');

  if (!loggedIn) {
    return (
      <LoginPage
        onLogin={() => {
          sessionStorage.setItem('loggedIn', '1');
          setLoggedIn(true);
        }}
      />
    );
  }
  return <App />;
}

ReactDOM.createRoot(document.getElementById('root')).render(
  <React.StrictMode>
    <Root />
  </React.StrictMode>
);
