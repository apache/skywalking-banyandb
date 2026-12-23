// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package integration_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/apache/skywalking-banyandb/fodc/agent/internal/flightrecorder"
	"github.com/apache/skywalking-banyandb/fodc/agent/internal/metrics"
)

var _ = DescribeTable("Flight recorder capacity",
	func(capacityBytes int64) {
		rawMetrics := []metrics.RawMetric{{Name: "cpu_usage"}, {Name: "memory_usage"}, {Name: "disk_usage"}}
		recorder := flightrecorder.NewFlightRecorder(capacityBytes)
		record := func(cycle int) {
			GinkgoHelper()
			for i := range rawMetrics {
				rawMetrics[i].Value = float64(cycle*len(rawMetrics) + i)
			}
			Expect(recorder.Update(rawMetrics)).To(Succeed())
		}
		record(0)
		datasources := recorder.GetDatasources()
		Expect(datasources).To(HaveLen(1))
		datasource := datasources[0]
		timestamps := datasource.GetTimestamps()
		initialCapacity := timestamps.Cap()
		Expect(initialCapacity).To(BeNumerically(">", 1))

		// Check allocated slots independently of the capacity estimator. Each timestamp
		// occupies eight bytes, each metric value eight and its time, in a buffer of the
		// same capacity, four.
		verify := func(lastCycle, expectedCapacity int, budget int64) {
			GinkgoHelper()
			Expect(recorder.GetCapacitySize()).To(Equal(budget))
			Expect(timestamps.Cap()).To(Equal(expectedCapacity))
			Expect(timestamps.GetAllValues()).To(HaveLen(expectedCapacity))
			buffers := datasource.GetMetrics()
			Expect(buffers).To(HaveLen(len(rawMetrics)))
			allocatedBytes := int64(timestamps.Cap()) * 8
			for i, metric := range rawMetrics {
				Expect(buffers).To(HaveKey(metric.Name))
				buffer := buffers[metric.Name]
				Expect(buffer.Cap()).To(Equal(expectedCapacity))
				allocatedBytes += int64(buffer.Cap()) * 12
				expected := make([]float64, expectedCapacity)
				for j := range expected {
					cycle := lastCycle - expectedCapacity + 1 + j
					expected[j] = float64(cycle*len(rawMetrics) + i)
				}
				Expect(buffer.GetAllValues()).To(Equal(expected), "metric %s must retain the newest samples in order", metric.Name)
			}
			Expect(allocatedBytes).To(BeNumerically("<=", budget), "sample and timestamp storage must fit the configured budget")
		}

		lastCycle := 3*initialCapacity + 7
		for cycle := 1; cycle <= lastCycle; cycle++ {
			record(cycle)
		}
		verify(lastCycle, initialCapacity, capacityBytes)

		reducedBytes := capacityBytes / 4
		recorder.SetCapacitySize(reducedBytes)
		reducedCapacity := timestamps.Cap()
		Expect(reducedCapacity).To(BeNumerically(">", 1))
		Expect(reducedCapacity).To(BeNumerically("<", initialCapacity))
		verify(lastCycle, reducedCapacity, reducedBytes)

		for range 3*reducedCapacity + 7 {
			lastCycle++
			record(lastCycle)
		}
		verify(lastCycle, reducedCapacity, reducedBytes)
	},
	Entry("keeps the newest samples within 8 KiB and shrinks to 2 KiB", int64(8<<10)),
	Entry("keeps the newest samples within 16 KiB and shrinks to 4 KiB", int64(16<<10)),
)
