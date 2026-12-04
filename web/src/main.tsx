import { StrictMode } from 'react';
import { createRoot } from 'react-dom/client';
import App from './App';
import { applyThemeToDocument, initialTheme } from './hooks/useTheme';
import './index.css';

const root = document.getElementById('root');
if (!root) throw new Error('Missing #root element in index.html');

// Before the first React render, so the graph never draws in the wrong theme.
applyThemeToDocument(initialTheme());

createRoot(root).render(
  <StrictMode>
    <App />
  </StrictMode>,
);
