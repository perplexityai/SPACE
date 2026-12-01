import type { TableAction, TablePaginationConfig } from 'antd/es/table/interface';

export function tablePagination(label: string, defaultPageSize = 25): TablePaginationConfig {
  return {
    defaultPageSize,
    showSizeChanger: true,
    pageSizeOptions: ['10', '25', '50', '100'],
    showTotal: (total, range) => `${range[0]}-${range[1]} of ${total} ${label}`,
  };
}

export interface TablePage {
  current: number;
  pageSize: number;
}

// A controlled table's page after its `onChange`. A new or cleared sort goes
// back to page 1 at the same page size, since the rows that sorted to the top
// are there; a page or size change takes what was asked for.
export function nextTablePage(
  prev: TablePage,
  action: TableAction,
  pagination: TablePaginationConfig,
): TablePage {
  if (action === 'sort') return { ...prev, current: 1 };
  return { current: pagination.current ?? 1, pageSize: pagination.pageSize ?? prev.pageSize };
}
