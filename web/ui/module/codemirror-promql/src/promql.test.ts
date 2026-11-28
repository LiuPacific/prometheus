// Copyright 2025 The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import { LanguageType, promQLLanguage, PromQLExtension } from './promql';
import { EditorState } from '@codemirror/state';
import { Parser } from './parser';
import { CompleteStrategy, newCompleteStrategy } from './complete';
import { CompletionContext, CompletionResult } from '@codemirror/autocomplete';

describe('PromQLExtension destroy', () => {
  it('should be safe to call destroy multiple times', () => {
    const extension = new PromQLExtension();
    // First call
    extension.destroy();
    // Second call should not throw
    expect(() => extension.destroy()).not.toThrow();
  });

  it('should call destroy on the complete strategy if available', () => {
    const extension = new PromQLExtension();

    // Set up a mock complete strategy with destroy
    let destroyCalled = false;
    const mockCompleteStrategy: CompleteStrategy = {
      promQL: (): CompletionResult | null => null,
      destroy: () => {
        destroyCalled = true;
      },
    };

    extension.setComplete({ completeStrategy: mockCompleteStrategy });
    extension.destroy();

    expect(destroyCalled).toBe(true);
  });

  it('should handle complete strategies without destroy method', () => {
    const extension = new PromQLExtension();

    // Set up a mock complete strategy without destroy
    const mockCompleteStrategy: CompleteStrategy = {
      promQL: (): CompletionResult | null => null,
    };

    extension.setComplete({ completeStrategy: mockCompleteStrategy });

    // Should not throw even though complete strategy has no destroy
    expect(() => extension.destroy()).not.toThrow();
  });
});

describe('Geo language and completions', () => {
  const enabledState = (doc: string, enabled: boolean) => EditorState.create({ doc, extensions: [promQLLanguage(LanguageType.PromQL, enabled)] });
  const query = 'geo_join(geo_bbox(geo_latest(positions, 2m), 0, 1, 2, 3, "CRS"), sum by (id) (temperature) > 90, "id")';

  it.each([true, false])('selects the server dialect (enabled: %s)', async (enabled) => {
    const p = new Parser(enabledState(query, enabled));
    p.analyze();
    expect(p.getDiagnostics().length === 0).toBe(enabled);

    const state = enabledState('geo_', enabled);
    const completion = await newCompleteStrategy().promQL(new CompletionContext(state, 4, true));
    const geo = completion?.options.filter((option) => option.label.startsWith('geo_'));
    expect(geo?.map((option) => option.label).sort()).toEqual(
      enabled ? ['geo_attr_eq', 'geo_attr_ge', 'geo_bbox', 'geo_count', 'geo_count_over_time', 'geo_join', 'geo_latest', 'geo_raw'] : []
    );
    if (enabled) {
      expect(geo?.find((option) => option.label === 'geo_join')?.detail).toContain('metricVector, key');
    }
    expect(completion?.options.some((option) => option.label === 'rate')).toBe(true);
  });

  it('checks variadic keys and result types', () => {
    for (const invalid of ['geo_join(geo_latest(p, 2m), up)', 'geo_count(up)', 'geo_count(geo_join(geo_latest(p,2m), up, "id"))']) {
      const p = new Parser(enabledState(invalid, true));
      p.analyze();
      expect(p.getDiagnostics().length).toBeGreaterThan(0);
    }
  });
});
