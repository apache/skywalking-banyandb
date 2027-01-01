/*
 * Licensed to Apache Software Foundation (ASF) under one or more contributor
 * license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright
 * ownership. Apache Software Foundation (ASF) licenses this file to you under
 * the Apache License, Version 2.0 (the "License"); you may
 * not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import React from 'react';
import { render, screen, fireEvent, waitFor } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';

import { apiDataSource } from '../data/api.js';
import { MeasureForm } from './MeasureForm.js';

vi.mock('../data/api.js', () => ({
  apiDataSource: {
    createMeasure: vi.fn(),
    updateMeasure: vi.fn(),
    deleteResource: vi.fn(),
    getResource: vi.fn(),
  },
}));

function makeWrapper() {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false }, mutations: { retry: false } } });
  function Wrapper({ children }: { children: React.ReactNode }) {
    return <QueryClientProvider client={qc}>{children}</QueryClientProvider>;
  }
  Wrapper.displayName = 'TestWrapper';
  return Wrapper;
}

// Drive controlled inputs synchronously. `fireEvent.change` sets the whole value
// in one committed React update, so the subsequent submit always validates against
// the intended state — unlike async `userEvent.type`, whose per-keystroke timing
// can race the synchronous submit under load and flake the suite.
function setValue(el: Element | null, value: string) {
  fireEvent.change(el as HTMLElement, { target: { value } });
}

function submitForm(container: HTMLElement) {
  fireEvent.submit(container.querySelector('#measure-form') as HTMLFormElement);
}

const GROUP = 'test-group';

describe('MeasureForm — create mode validation', () => {
  it('requires a name', async () => {
    const { container } = render(<MeasureForm mode="create" groupName={GROUP} onClose={vi.fn()} />, { wrapper: makeWrapper() });
    submitForm(container);
    await waitFor(() => expect(screen.getByText('Name is required.')).toBeInTheDocument());
  });

  it('requires each tag family to have a name', async () => {
    const { container } = render(<MeasureForm mode="create" groupName={GROUP} onClose={vi.fn()} />, { wrapper: makeWrapper() });
    setValue(screen.getByPlaceholderText('service_cpm_minute'), 'mymeasure');
    setValue(screen.getByPlaceholderText('Family name'), '');
    submitForm(container);
    await waitFor(() => expect(screen.getByText('Each tag family must have a name.')).toBeInTheDocument());
  });

  it('requires all tag names to be non-empty', async () => {
    const { container } = render(<MeasureForm mode="create" groupName={GROUP} onClose={vi.fn()} />, { wrapper: makeWrapper() });
    setValue(screen.getByPlaceholderText('service_cpm_minute'), 'mymeasure');
    // default family='default', tag name is empty — submit without filling it
    submitForm(container);
    await waitFor(() => expect(screen.getByText('All tags in family "default" must have names.')).toBeInTheDocument());
  });

  it('rejects tag names containing "#"', async () => {
    const { container } = render(<MeasureForm mode="create" groupName={GROUP} onClose={vi.fn()} />, { wrapper: makeWrapper() });
    setValue(screen.getByPlaceholderText('service_cpm_minute'), 'mymeasure');
    setValue(screen.getByPlaceholderText('tag_name'), 'bad#tag');
    submitForm(container);
    await waitFor(() => expect(screen.getByText('Tag name "bad#tag" must not contain "#".')).toBeInTheDocument());
  });

  it('requires all field names to be non-empty when fields are present', async () => {
    const { container } = render(<MeasureForm mode="create" groupName={GROUP} onClose={vi.fn()} />, { wrapper: makeWrapper() });
    setValue(screen.getByPlaceholderText('service_cpm_minute'), 'mymeasure');
    setValue(screen.getByPlaceholderText('tag_name'), 'mytag');
    fireEvent.click(screen.getByRole('button', { name: /Add field/ }));
    // field name input is empty — submit without filling it
    submitForm(container);
    await waitFor(() => expect(screen.getByText('All fields must have a name.')).toBeInTheDocument());
  });

  it('requires at least one entity tag', async () => {
    const { container } = render(<MeasureForm mode="create" groupName={GROUP} onClose={vi.fn()} />, { wrapper: makeWrapper() });
    setValue(screen.getByPlaceholderText('service_cpm_minute'), 'mymeasure');
    setValue(screen.getByPlaceholderText('tag_name'), 'mytag');
    // valid name + valid tag, no fields, but no entity tag selected
    submitForm(container);
    await waitFor(() => expect(screen.getByText('Select at least one entity tag.')).toBeInTheDocument());
  });

  it('does not offer COMPRESSION_METHOD_UNSPECIFIED for new fields', () => {
    const { container } = render(<MeasureForm mode="create" groupName={GROUP} onClose={vi.fn()} />, { wrapper: makeWrapper() });
    fireEvent.click(screen.getByRole('button', { name: /Add field/ }));
    expect(container.querySelector('option[value="COMPRESSION_METHOD_UNSPECIFIED"]')).toBeNull();
  });
});

describe('MeasureForm — edit mode immutable fields', () => {
  beforeEach(() => {
    // Keep the getResource query pending so edit pre-fill doesn't interfere with assertions
    vi.mocked(apiDataSource.getResource).mockReturnValue(new Promise(() => {}) as never);
  });

  it('name is read-only and pre-filled with the resource name', () => {
    render(
      <MeasureForm mode="edit" groupName={GROUP} initialName="mymeasure" onClose={vi.fn()} />,
      { wrapper: makeWrapper() },
    );
    const nameInput = screen.getByPlaceholderText('service_cpm_minute');
    expect(nameInput).toHaveAttribute('readonly');
    expect(nameInput).toHaveValue('mymeasure');
  });
});

describe('MeasureForm — deprecated encoding compatibility', () => {
  it('omits encoding from new fields and does not offer an encoding selector', async () => {
    vi.mocked(apiDataSource.createMeasure).mockResolvedValue({} as never);
    const { container } = render(<MeasureForm mode="create" groupName={GROUP} onClose={vi.fn()} />, { wrapper: makeWrapper() });
    setValue(screen.getByPlaceholderText('service_cpm_minute'), 'mymeasure');
    setValue(screen.getByPlaceholderText('tag_name'), 'mytag');
    fireEvent.click(screen.getByRole('button', { name: 'mytag' }));
    fireEvent.click(screen.getByRole('button', { name: /Add field/ }));
    setValue(screen.getByPlaceholderText('field_name'), 'value');
    expect(container.querySelector('option[value^="ENCODING_METHOD_"]')).toBeNull();
    submitForm(container);
    await waitFor(() => expect(apiDataSource.createMeasure).toHaveBeenCalled());
    const request = vi.mocked(apiDataSource.createMeasure).mock.lastCall![0];
    expect(request.measure.fields[0]).not.toHaveProperty('encodingMethod');
  });

  it.each(['ENCODING_METHOD_GORILLA', 'ENCODING_METHOD_UNSPECIFIED', undefined])(
    'preserves existing encoding %s when editing without adding it to new fields', async (encodingMethod) => {
      vi.mocked(apiDataSource.updateMeasure).mockClear();
      vi.mocked(apiDataSource.getResource).mockResolvedValue({
        metadata: { name: 'mymeasure', group: GROUP },
        tagFamilies: [{ name: 'default', tags: [{ name: 'mytag', type: 'TAG_TYPE_STRING' }] }],
        fields: [{ name: 'old_value', fieldType: 'FIELD_TYPE_INT', compressionMethod: 'COMPRESSION_METHOD_ZSTD',
          ...(encodingMethod !== undefined ? { encodingMethod } : {}) }],
        entity: { tagNames: ['mytag'] },
        interval: '1m',
      } as never);
      vi.mocked(apiDataSource.updateMeasure).mockResolvedValue({} as never);
      const { container } = render(
        <MeasureForm mode="edit" groupName={GROUP} initialName="mymeasure" onClose={vi.fn()} />,
        { wrapper: makeWrapper() },
      );
      await screen.findByDisplayValue('old_value');
      expect(container.querySelector('option[value^="ENCODING_METHOD_"]')).toBeNull();
      fireEvent.click(screen.getByRole('button', { name: /Add field/ }));
      setValue(screen.getAllByPlaceholderText('field_name')[1], 'new_value');
      submitForm(container);
      await waitFor(() => expect(apiDataSource.updateMeasure).toHaveBeenCalled());
      const request = vi.mocked(apiDataSource.updateMeasure).mock.lastCall![2];
      if (encodingMethod !== undefined) {
        expect(request.measure.fields[0]).toHaveProperty('encodingMethod', encodingMethod);
      } else {
        expect(request.measure.fields[0]).not.toHaveProperty('encodingMethod');
      }
      expect(request.measure.fields[1]).not.toHaveProperty('encodingMethod');
    },
  );
});
