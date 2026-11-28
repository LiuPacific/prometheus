import React from 'react';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { EditorView } from '@codemirror/view';
import ExpressionInput from './ExpressionInput';

const defaultProps = {
  value: 'node_cpu',
  queryHistory: [],
  metricNames: [],
  executeQuery: jest.fn(),
  onExpressionChange: jest.fn(),
  loading: false,
  enableAutocomplete: true,
  enableHighlighting: true,
  enableLinter: true,
};

describe('ExpressionInput', () => {
  const getSelection = document.getSelection;

  beforeAll(() => {
    document.getSelection = () =>
      ({
        addRange: jest.fn(),
        collapse: jest.fn(),
        removeAllRanges: jest.fn(),
      }) as unknown as Selection;
  });

  afterAll(() => {
    document.getSelection = getSelection;
  });

  beforeEach(() => {
    fetchMock.resetMocks();
    fetchMock.mockResponse(JSON.stringify({ status: 'success', data: {} }));
    defaultProps.executeQuery.mockClear();
    defaultProps.onExpressionChange.mockClear();
  });

  it('renders a CodeMirror expression and executes the query', async () => {
    const { container } = render(<ExpressionInput {...defaultProps} />);

    expect(container.querySelector('.expression-input')).toBeTruthy();
    expect(container.querySelector('.cm-expression-input')?.textContent).toContain('node_cpu');
    expect(container.querySelector('[data-icon="magnifying-glass"]')).toBeTruthy();

    const execute = await screen.findByRole('button', { name: 'Execute' });
    expect(execute.classList.contains('btn-primary')).toBe(true);
    fireEvent.click(execute);
    expect(defaultProps.executeQuery).toHaveBeenCalledTimes(1);
  });

  it('uses the dialect advertised by the server for the active editor', async () => {
    fetchMock.mockResponseOnce(JSON.stringify({ status: 'success', data: { promql_functions: { geo_join: true } } }));
    const { container } = render(<ExpressionInput {...defaultProps} />);
    const editor = container.querySelector<HTMLElement>('.cm-content')!;
    await waitFor(() => expect(EditorView.findFromDOM(editor)?.state.languageDataAt('promqlGeoFunctions', 0)).toContain(true));
    expect(fetchMock.mock.calls[0][0]).toMatch(/\/api\/v1\/features$/);
  });

  it('shows a spinner while loading', async () => {
    const { container } = render(<ExpressionInput {...defaultProps} loading />);

    await waitFor(() => expect(container.querySelector('[data-icon="spinner"]')).toBeTruthy());
    expect(container.querySelector('[data-icon="magnifying-glass"]')).toBeNull();
  });
});
