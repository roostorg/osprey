import { afterEach, describe, expect, it } from '@rstest/core';
import { cleanup, fireEvent, render, screen } from '@testing-library/react';
import { MemoryRouter } from 'react-router-dom';

import NavBar from './NavBar';

afterEach(() => {
  cleanup();
  window.localStorage.removeItem('osprey-sidebar-expanded');
});

describe('NavBar', () => {
  it('keeps the same focused toggle first in the header in both states', () => {
    render(
      <MemoryRouter>
        <NavBar>Content</NavBar>
      </MemoryRouter>
    );

    const toggle = screen.getByRole('button', { name: 'Collapse sidebar' });
    toggle.focus();
    expect(toggle.parentElement?.firstElementChild).toBe(toggle);
    expect(toggle.getAttribute('aria-expanded')).toBe('true');

    fireEvent.click(toggle);
    expect(screen.getByRole('button', { name: 'Expand sidebar' })).toBe(toggle);
    expect(toggle.parentElement?.firstElementChild).toBe(toggle);
    expect(toggle.getAttribute('aria-expanded')).toBe('false');
    expect(document.activeElement).toBe(toggle);
    expect(screen.queryByRole('link', { name: 'Osprey home' })).toBeNull();

    fireEvent.click(toggle);
    expect(screen.getByRole('button', { name: 'Collapse sidebar' })).toBe(toggle);
    expect(toggle.getAttribute('aria-expanded')).toBe('true');
    expect(document.activeElement).toBe(toggle);
    expect(screen.getByRole('link', { name: 'Osprey home' })).toBeTruthy();
  });
});
