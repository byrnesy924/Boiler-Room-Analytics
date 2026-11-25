// Builds the `messages` list for a turn (contract 6.1). The back end is stateless, so the client
// sends the visible history each time, trimmed to the contract's limits, newest kept.
import type { ChatMessage } from './transport';

export const MAX_MESSAGES = 20;
export const MAX_CHARS = 16_000;
/** Per user message (contract 6.6, item 8); the composer stops typing beyond it. */
export const MAX_QUESTION_CHARS = 2_000;

/** A previous turn as history: only answered turns count (a failed turn has no answer). */
export type HistoryTurn = { question: string; answer: string };

/**
 * Previous turns plus the new question, oldest first, roles alternating, ending with the
 * question. Whole turns are dropped from the oldest end until both limits hold; the new
 * question is always kept.
 */
export function buildMessages(history: readonly HistoryTurn[], question: string): ChatMessage[] {
  const turns = history.filter((t) => t.answer.trim() !== '');
  let budget = MAX_CHARS - question.length;
  let slots = MAX_MESSAGES - 1;
  let first = turns.length;
  while (first > 0) {
    const turn = turns[first - 1] as HistoryTurn;
    const size = turn.question.length + turn.answer.length;
    if (slots < 2 || size > budget) break;
    budget -= size;
    slots -= 2;
    first--;
  }
  return [
    ...turns.slice(first).flatMap((t): ChatMessage[] => [
      { role: 'user', content: t.question },
      { role: 'assistant', content: t.answer },
    ]),
    { role: 'user', content: question },
  ];
}
