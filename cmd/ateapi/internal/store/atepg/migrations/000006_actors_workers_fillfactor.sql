-- Copyright 2026 The Agent Substrate Authors
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- +goose Up

-- Reserve 25% free space per heap page on high-churn tables so frequent state
-- transitions stay on-page as Heap-Only Tuples (HOT) without index churn.
ALTER TABLE actors SET (fillfactor = 75);
ALTER TABLE workers SET (fillfactor = 75);
