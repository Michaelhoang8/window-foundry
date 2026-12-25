# Wet paint

The newest part of a chart is often unfinished. Germany counted COVID hospital stays day by day, but reports kept coming in for weeks. On 492 of the 608 days when cases were rising, the chart said they were falling.

![Orange bars grow over a pale blue wall. The newest ones droop, while dashed lines show they really kept climbing](docs/images/paint.webp)

**Try it:** download [`wet/index.html`](wet/index.html) and open it. It’s one file and works offline.

Move through three years and see what the chart showed each day, next to where it ended up. In autumn 2021 it said “going down” for 52 days straight while the weekly total went from 2,555 to 10,561.

There are two ways out, and you can try both:

- **Guess the finish.** See how much recent numbers grew after they were first printed, and assume today’s will do the same. The chart is then wrong on 37 of those days instead of 492.
- **Wait.** Ignore the newest week and the chart is right 91% of the time, but you’re a week behind.

## Late weather

Computers that add up live data have the same problem: when is a total finished? This half handles it with Kafka, the tool a lot of companies use for live data. It replays a year of real Calgary weather with some readings arriving late, twice or broken.

![A week of Calgary temperatures, with controls for replaying it](docs/images/weather.webp)

You choose how long to wait and how late is too late, then watch the totals close. Pull the plug halfway and it carries on from where it was.

You need Python 3.13 and Docker:

```sh
python -m pip install -r requirements.txt
python scripts/broker.py start
python -m foundry.server --workspace .runtime/demo --port 8910
```

Open http://127.0.0.1:8910. When you’re done, `python scripts/broker.py stop` shuts Kafka down.

- **Nothing is counted twice,** even when Kafka delivers it twice.
- **Nothing is lost in a crash.** A reading, its total and the place it’s up to are saved together or not at all.
- **Broken messages are set aside** with the reason, not dropped.
- **A separate program checks every total** by working it out again from the original weather files.

<details>
<summary><b>Good to know</b></summary>

- Every bar in the chart is a week’s total. “Rising” means higher than the week before.
- A day in the chart is when an infection was registered. The hospital stay is added later, sometimes because it started later.
- The hospital reports are real, and so are their delays. The weather is real too, but its delays are made up.
- Kafka runs as a single copy on your own computer. It isn’t set up to survive losing a machine.
- More: [how it’s built](docs/ARCHITECTURE.md), [how to run it](docs/RUNBOOK.md), [where the data comes from](docs/DATA.md), [how it was tested](docs/VALIDATION.md), [the first version](legacy/README.md).

</details>

## Checking it

```sh
python -m unittest discover -s tests
npm test
node --test wet/late.test.js
```

The chart’s numbers are worked out twice, once by the page and once by a Python test that starts from the raw reports. Another test scrambles the future and checks that the guess doesn’t change.

Code: [MIT](LICENSE). Hospital reports: Robert Koch Institute, CC BY 4.0, by way of the Karlsruhe Institute of Technology. Weather: Environment and Climate Change Canada. Fonts: Rubik and Rubik Wet Paint, under the SIL Open Font License. [Details](THIRD_PARTY.md).
