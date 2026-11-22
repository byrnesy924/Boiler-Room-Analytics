import { useCallback, useEffect, useState } from 'react';
import type { ThemeName } from '../graph/style';

const STORAGE_KEY = 'br-theme';
const LIGHT_QUERY = '(prefers-color-scheme: light)';

/** The viewer's explicit choice, if any. Storage can be blocked (private mode): then null. */
export function storedTheme(): ThemeName | null {
  try {
    const value = window.localStorage.getItem(STORAGE_KEY);
    return value === 'light' || value === 'dark' ? value : null;
  } catch {
    return null;
  }
}

function storeTheme(theme: ThemeName): void {
  try {
    window.localStorage.setItem(STORAGE_KEY, theme);
  } catch {
    // Not persisted; the toggle still works for this visit.
  }
}

export function systemTheme(): ThemeName {
  return typeof window.matchMedia === 'function' && window.matchMedia(LIGHT_QUERY).matches
    ? 'light'
    : 'dark';
}

/** The stored choice, else the operating system's preference. */
export function initialTheme(): ThemeName {
  return storedTheme() ?? systemTheme();
}

/** index.css switches the DOM tokens on this attribute. */
export function applyThemeToDocument(theme: ThemeName): void {
  document.documentElement.dataset.theme = theme;
}

/**
 * The current theme and a toggle. Follows the system preference until the viewer picks one;
 * the pick is remembered on this device.
 */
export function useTheme(): [ThemeName, () => void] {
  const [theme, setTheme] = useState<ThemeName>(initialTheme);

  useEffect(() => applyThemeToDocument(theme), [theme]);

  useEffect(() => {
    if (typeof window.matchMedia !== 'function') return;
    const query = window.matchMedia(LIGHT_QUERY);
    const onChange = () => {
      if (storedTheme() === null) setTheme(query.matches ? 'light' : 'dark');
    };
    query.addEventListener('change', onChange);
    return () => query.removeEventListener('change', onChange);
  }, []);

  const toggle = useCallback(() => {
    const next = theme === 'dark' ? 'light' : 'dark';
    storeTheme(next);
    setTheme(next);
  }, [theme]);

  return [theme, toggle];
}
