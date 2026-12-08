import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import App from '../pages/App';
import { get, post } from '../services/api';

vi.mock('../services/api', () => ({
  get: vi.fn(), post: vi.fn(), patch: vi.fn(), remove: vi.fn(),
}));
vi.mock('../components/Charts', () => ({
  default: () => <div data-testid="chart">Revenue chart</div>,
}));

const analytics = {
  revenue: 1250, orders: 3, average_order_value: 416.67, units: 5,
  monthly: [{ month: '2026-01', revenue: 1250, orders: 3 }],
  top_products: [], categories: [], regions: [],
};
const source = {
  source_id: 'sample_orders', name: 'Sample orders', type: 'CSV', location: 'orders.csv',
  status: 'ready', enabled: true, records_loaded: 3, last_ingested_at: null,
  record_path: '', page_param: null, page_size: 100, watermark_field: 'order_date',
};

beforeEach(() => {
  vi.mocked(get).mockImplementation((async (path: string) => {
    if (path === '/analytics') return analytics;
    if (path.startsWith('/runs')) return [];
    if (path === '/pipelines') return [{ name: 'sample_orders', description: 'Sample feed', schedule: 'daily', status: 'success', last_run: null }];
    if (path === '/sources') return [source];
    if (path === '/quality') return { validated: 3, accepted: 3, rejected: 0, duplicates: 0, score: 100, history: [] };
    if (path.startsWith('/rejections')) return { total: 0, items: [] };
    if (path === '/warehouse') return [{ name: 'fact_orders', description: 'Order facts', records: 3 }];
    if (path === '/settings') return { environment: 'development', database: 'sqlite', admin_api_protected: false, rest_source_hosts_allowlisted: false };
    throw new Error(`Unexpected API path: ${path}`);
  }) as typeof get);
  vi.mocked(post).mockResolvedValue({ id: 1, status: 'success', loaded: 3, rejected: 0 } as never);
});
afterEach(() => { cleanup(); sessionStorage.clear(); localStorage.clear(); });

describe('DataFlow dashboard', () => {
  it('renders live overview metrics and chart', async () => {
    render(<App/>);
    expect(await screen.findByText('$1,250')).toBeTruthy();
    expect(await screen.findByTestId('chart')).toBeTruthy();
    expect(screen.getByText('3 order records')).toBeTruthy();
  });

  it('runs the sample pipeline and reports completion', async () => {
    const user = userEvent.setup();
    render(<App/>);
    await user.click(await screen.findByRole('button', { name: /Run pipeline/i }));
    expect((await screen.findByRole('status')).textContent).toContain('3 new records loaded');
    expect(post).toHaveBeenCalledWith('/pipelines/run', { source_id: 'sample_orders' });
  });

  it('loads source records and validates the source setup form', async () => {
    const user = userEvent.setup();
    render(<App/>);
    await user.click(screen.getByRole('button', { name: 'Data Sources' }));
    expect(await screen.findByText('Sample orders')).toBeTruthy();
    await user.click(screen.getByRole('button', { name: 'Add data source' }));
    expect(screen.getByLabelText('Source name')).toBeTruthy();
    expect((screen.getByLabelText('Source name') as HTMLInputElement).required).toBe(true);
  });

  it('shows quality values and the rejected-row empty state', async () => {
    const user = userEvent.setup();
    render(<App/>);
    await user.click(screen.getByRole('button', { name: 'Data Quality' }));
    expect(await screen.findByText('100%')).toBeTruthy();
    expect(await screen.findByText('No rejected rows')).toBeTruthy();
  });

  it('keeps a refresh control available after navigation', async () => {
    render(<App/>);
    await screen.findByText('$1,250');
    fireEvent.click(screen.getAllByRole('button', { name: 'Refresh data' })[0]);
    await waitFor(() => expect(get).toHaveBeenCalledWith('/analytics'));
  });
});
