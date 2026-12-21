// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package pkg_test

import (
	"time"

	lib "github.com/bborbe/agent"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	agentv1 "github.com/bborbe/agent-task-executor/k8s/apis/agent.benjamin-borbe.de/v1"
	"github.com/bborbe/agent-task-executor/pkg"
)

var _ = Describe("EffectiveRunWindow", func() {
	// The factory's window: Mon–Fri 20:00–06:00, Sat–Sun all day, Europe/Berlin.
	agentWindow := &agentv1.RunWindow{
		Timezone:      "Europe/Berlin",
		WeekdayStart:  "20:00",
		WeekdayEnd:    "06:00",
		WeekendAllDay: true,
	}
	berlin := func(year int, month time.Month, day, hour, minute int) time.Time {
		return time.Date(year, month, day, hour, minute, 0, 0, mustLocation("Europe/Berlin"))
	}
	// Monday 2026-12-21 15:00 — business hours, outside the agent's window.
	daytime := berlin(2026, time.December, 21, 15, 0)

	alwaysOpen := map[string]interface{}{
		"timezone":        "Europe/Berlin",
		"weekday_start":   "00:00",
		"weekday_end":     "00:00",
		"weekend_all_day": true,
	}
	taskWith := func(fields map[string]interface{}) lib.Task {
		return lib.Task{Frontmatter: lib.TaskFrontmatter(fields)}
	}
	admitted := func(task lib.Task, now time.Time) bool {
		inside, _ := pkg.IsWithinRunWindow(now, pkg.EffectiveRunWindow(task, agentWindow))
		return inside
	}

	It("uses the agent's window when the task carries none", func() {
		task := taskWith(map[string]interface{}{"status": "in_progress"})
		Expect(pkg.EffectiveRunWindow(task, agentWindow)).To(BeIdenticalTo(agentWindow))
		Expect(admitted(task, daytime)).To(BeFalse())
	})

	It("admits a task with an operator-set always-open window outside the agent's window", func() {
		task := taskWith(map[string]interface{}{
			"run_window":        alwaysOpen,
			"run_window_set_by": "operator",
		})
		Expect(admitted(task, daytime)).To(BeTrue())
		Expect(admitted(task, berlin(2026, time.December, 22, 9, 30))).To(BeTrue())
		Expect(admitted(task, berlin(2026, time.December, 26, 12, 0))).To(BeTrue())
	})

	It("ignores a task window set by an agent and judges it by the agent's window", func() {
		task := taskWith(map[string]interface{}{
			"run_window":        alwaysOpen,
			"run_window_set_by": "trading-strategy-prototype-agent",
		})
		Expect(pkg.EffectiveRunWindow(task, agentWindow)).To(BeIdenticalTo(agentWindow))
		Expect(admitted(task, daytime)).To(BeFalse())
		Expect(admitted(task, berlin(2026, time.December, 21, 20, 5))).To(BeTrue())
	})

	It("ignores a task window with no provenance at all", func() {
		task := taskWith(map[string]interface{}{"run_window": alwaysOpen})
		Expect(pkg.EffectiveRunWindow(task, agentWindow)).To(BeIdenticalTo(agentWindow))
	})

	It("reads a YAML-decoded map keyed by interface{}", func() {
		task := taskWith(map[string]interface{}{
			"run_window": map[interface{}]interface{}{
				"timezone":      "Europe/Berlin",
				"weekday_start": "08:00",
				"weekday_end":   "18:00",
			},
			"run_window_set_by": "operator",
		})
		Expect(admitted(task, daytime)).To(BeTrue())
		Expect(admitted(task, berlin(2026, time.December, 21, 19, 0))).To(BeFalse())
	})

	It("lets a task narrow the window as well as widen it", func() {
		task := taskWith(map[string]interface{}{
			"run_window":        map[string]interface{}{"weekend_all_day": true},
			"run_window_set_by": "operator",
		})
		Expect(admitted(task, berlin(2026, time.December, 21, 22, 0))).To(BeFalse())
		Expect(admitted(task, berlin(2026, time.December, 26, 12, 0))).To(BeTrue())
	})

	DescribeTable(
		"fails closed on a malformed operator-set window",
		func(raw interface{}) {
			task := taskWith(map[string]interface{}{
				"run_window":        raw,
				"run_window_set_by": "operator",
			})
			// Closed at every hour of a weekday and on the weekend, including the
			// agent's own night hours: a typo never falls back to a wider window.
			Expect(admitted(task, daytime)).To(BeFalse())
			Expect(admitted(task, berlin(2026, time.December, 21, 22, 0))).To(BeFalse())
			Expect(admitted(task, berlin(2026, time.December, 26, 12, 0))).To(BeFalse())
		},
		Entry("an unparseable clock", map[string]interface{}{
			"weekday_start": "twenty", "weekday_end": "06:00",
		}),
		Entry("an out-of-range hour", map[string]interface{}{
			"weekday_start": "25:00", "weekday_end": "06:00",
		}),
		Entry("an unknown zone", map[string]interface{}{
			"timezone": "Europe/Nowhere", "weekday_start": "00:00", "weekday_end": "00:00",
		}),
		Entry("an unknown key", map[string]interface{}{
			"weekday_start": "00:00", "weekday_end": "00:00", "weekend_alldays": true,
		}),
		Entry("a wrong value type", map[string]interface{}{
			"weekday_start": "00:00", "weekday_end": "00:00", "weekend_all_day": "yes",
		}),
		Entry("only one end of the weekday pair", map[string]interface{}{
			"weekday_start": "08:00",
		}),
		Entry("a scalar instead of a map", "always"),
		Entry("an empty value", nil),
	)
})

var _ = Describe("SecondsUntilRunWindowClose with a task window", func() {
	berlin := func(day, hour, minute int) time.Time {
		return time.Date(
			2026,
			time.December,
			day,
			hour,
			minute,
			0,
			0,
			mustLocation("Europe/Berlin"),
		)
	}

	It("reports no close for an always-open window, so the run budget alone caps the Job", func() {
		window := &agentv1.RunWindow{
			Timezone: "Europe/Berlin", WeekdayStart: "00:00", WeekdayEnd: "00:00", WeekendAllDay: true,
		}
		_, ok := pkg.SecondsUntilRunWindowClose(berlin(21, 15, 0), window)
		Expect(ok).To(BeFalse())
	})

	It("caps at the task window's own close", func() {
		window := &agentv1.RunWindow{
			Timezone: "Europe/Berlin", WeekdayStart: "08:00", WeekdayEnd: "18:00",
		}
		remaining, ok := pkg.SecondsUntilRunWindowClose(berlin(21, 17, 0), window)
		Expect(ok).To(BeTrue())
		Expect(remaining).To(Equal(int32(3600)))
	})
})

var _ = Describe("TokenWindowStart", func() {
	window := &agentv1.RunWindow{
		Timezone:      "Europe/Berlin",
		WeekdayStart:  "20:00",
		WeekdayEnd:    "06:00",
		WeekendAllDay: true,
	}
	berlin := func(day, hour, minute int) time.Time {
		return time.Date(
			2026,
			time.December,
			day,
			hour,
			minute,
			0,
			0,
			mustLocation("Europe/Berlin"),
		)
	}

	counted := func(now, completed time.Time) bool {
		since, ok := pkg.TokenWindowStart(now, window)
		Expect(ok).To(BeTrue())
		return !completed.Before(since)
	}

	It("sums a plain weekday night from the previous close plus the tail grace", func() {
		since, ok := pkg.TokenWindowStart(berlin(22, 20, 5), window)
		Expect(ok).To(BeTrue())
		Expect(since).To(BeTemporally("==", berlin(22, 6, 30)))
	})

	It("charges a run completed at 16:00 to the window that opens the same evening", func() {
		Expect(counted(berlin(22, 20, 5), berlin(22, 16, 0))).To(BeTrue())
	})

	It("does not charge that run to the next day's window", func() {
		Expect(counted(berlin(23, 20, 5), berlin(22, 16, 0))).To(BeFalse())
	})

	It("leaves a night's deadline-killed tail run with that night, not the next", func() {
		// Admitted before 06:00, stopped by its deadline at the close, completed_at 06:00:30.
		tail := time.Date(2026, time.December, 22, 6, 0, 30, 0, mustLocation("Europe/Berlin"))
		Expect(counted(berlin(22, 20, 5), tail)).To(BeFalse())
	})

	It("counts runs completed inside the current window", func() {
		Expect(counted(berlin(22, 23, 0), berlin(22, 21, 0))).To(BeTrue())
	})

	It("spans the weekend: Monday night sums from the weekend's close", func() {
		// The weekend admits Saturday and Sunday all day; the Sunday-night half
		// of a weekday window is attributed to Sunday, so Monday 00:00-06:00 is
		// closed and the previous window closes at Monday 00:00.
		since, ok := pkg.TokenWindowStart(berlin(21, 20, 5), window)
		Expect(ok).To(BeTrue())
		Expect(since).To(BeTemporally("==", berlin(21, 0, 30)))
	})

	It("keeps the current window's start when the gap is shorter than the grace", func() {
		// Weekdays 06:20-06:00: a 20-minute gap, shorter than the 30-minute grace.
		short := &agentv1.RunWindow{
			Timezone:     "Europe/Berlin",
			WeekdayStart: "06:20",
			WeekdayEnd:   "06:00",
		}
		since, ok := pkg.TokenWindowStart(berlin(22, 6, 25), short)
		Expect(ok).To(BeTrue())
		Expect(since).To(BeTemporally("==", berlin(22, 6, 20)))
	})

	It("reports no window to sum for a nil or an always-open window", func() {
		_, ok := pkg.TokenWindowStart(berlin(22, 20, 5), nil)
		Expect(ok).To(BeFalse())
		alwaysOpen := &agentv1.RunWindow{
			Timezone: "Europe/Berlin", WeekdayStart: "00:00", WeekdayEnd: "00:00", WeekendAllDay: true,
		}
		_, ok = pkg.TokenWindowStart(berlin(22, 20, 5), alwaysOpen)
		Expect(ok).To(BeFalse())
	})

	It("keeps wall-clock times across the spring DST change", func() {
		// Europe/Berlin moves to summer time on Sunday 2027-03-28; Tuesday 30th's
		// sum starts at that morning's 06:00 close plus the grace, in local time.
		since, ok := pkg.TokenWindowStart(
			time.Date(2027, time.March, 30, 20, 5, 0, 0, mustLocation("Europe/Berlin")), window,
		)
		Expect(ok).To(BeTrue())
		Expect(
			since,
		).To(BeTemporally("==", time.Date(2027, time.March, 30, 6, 30, 0, 0, mustLocation("Europe/Berlin"))))
	})

	It("reports no window to sum outside the agent's window", func() {
		_, ok := pkg.TokenWindowStart(berlin(21, 15, 0), window)
		Expect(ok).To(BeFalse())
	})
})
