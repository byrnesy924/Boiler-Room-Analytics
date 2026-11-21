import { Component, type ReactNode } from 'react';

type Props = { fallback: (error: unknown, reset: () => void) => ReactNode; children: ReactNode };
type State = { error: unknown; hasError: boolean };

/**
 * Catches errors thrown while rendering children: a lazy chunk that fails to download, or
 * buildGraph rejecting a dangling edge. React only supports this as a class component.
 */
export class ErrorBoundary extends Component<Props, State> {
  state: State = { error: null, hasError: false };

  static getDerivedStateFromError(error: unknown): State {
    return { error, hasError: true };
  }

  reset = () => this.setState({ error: null, hasError: false });

  render() {
    return this.state.hasError
      ? this.props.fallback(this.state.error, this.reset)
      : this.props.children;
  }
}
