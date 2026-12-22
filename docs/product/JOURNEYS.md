# Journeys

The [use cases](USE_CASES.md) in the order a person meets them. Each table says what should happen. The lines under it say what doesn't yet.

A journey counts as walked only when one run goes through every step. No journey has been walked yet.

## 1. First table on my laptop

| I do | I see | If it fails, I'm told |
| --- | --- | --- |
| Install the database and the ORM | Both say their version | What my machine is missing |
| Start it | It is ready, and on which address | Which port, folder or setting is wrong |
| Write my model and create the table | The table, with its columns and indexes | Which column is wrong, before anything is sent |
| Insert rows and read them back | The same values | Which row and column, and that nothing was saved |
| Turn my laptop off and on, and start it with the same command | Everything I saved | What is wrong, and the one command that repairs it |

Missing today
- No ready binary. I compile it with cargo.
- `npm install` doesn't find the TypeScript ORM.
- No decimals, dates or bytes, and no indexes from my model.
- After a full stop I have to add `--cold-start`.

## 2. My app goes to production

| I do | I see | If it fails, I'm told |
| --- | --- | --- |
| Add two machines to the one I have | Three copies of my data. My app never stopped | Which machine can't be reached or hasn't caught up |
| Give each app its own credential | Each one reaches only its tables | Which permission is missing |
| Turn on encryption | Nothing readable on the network, the disk or the backups | Which certificate or key is wrong |
| Schedule backups and try a restore | The age, the size and the last good check of each one | Which backup is bad, before I need it |
| Connect my dashboard and alerts | Requests, errors, times, disk and memory | Which alert fired and what to do |

Missing today
- One machine can't become three. I would export and import.
- One shared token opens everything.
- No encryption on the disk, no standard metrics, no scheduled backups.

## 3. A bad day

| I do | I see | If it fails, I'm told |
| --- | --- | --- |
| Nothing. A machine dies | My app goes on within 10 s | How many good copies are left |
| Replace it with a new one | Three copies again, while people work | How far it got, and how to go on |
| Nothing. The disk fills up | Reads go on. Writes return when there is room | Before it is full, and which machine |
| Nothing. The power goes everywhere | It comes back by itself with everything acknowledged | Which machine it waits for |
| Undo a table somebody deleted | The database as it was one second before, next to the running one | Which moments I can choose from |
| Start again after losing every machine | Everything up to the last minute | What the last minute was |

Missing today
- A machine that returns with an empty disk is trusted as if it had kept its data.
- A power cut can lose acknowledged writes in the cases the November review found. The fixes aren't merged.
- A full stop in the middle of a split can leave a table unreadable.
- I can't restore to a chosen moment.

## 4. Move money

| I do | I see | If it fails, I'm told |
| --- | --- | --- |
| Move money between two accounts and write it in the ledger | All three changes or none | That nothing was applied, and whether to try again |
| Take the last 10 euros from two phones at once | One works | The other one: not enough money |
| Send it again because the reply was lost | The first answer. The money moved once | If the outcome is still unknown, and how to ask |
| Add up every account while people pay | A total that is right to the cent | Never a mixture of two moments |
| Show an auditor who changed what | A complete list that can't have been edited | If an entry is missing or changed |

Missing today
- No transactions, decimals, checks or audit list. This journey can't be walked at all.
- A repeated write is sometimes answered with something else than the first time.

## 5. Change things while people work

| I do | I see | If it fails, I'm told |
| --- | --- | --- |
| Add a column with a default | Old and new versions of my app both work | Which rows or requests don't fit |
| Add an index to a table of millions | Its progress. Then my query is quick | Why it stopped. Nothing half-made is used |
| Make a column unique | It is, from now on | Which rows are repeated |
| Update the database, one machine at a time | No pause longer than 10 s | Which machine couldn't. The others go on |
| Go back, because I don't like the new version | Everything written in between | If the new version wrote something the old one can't read, before it does |

Missing today
- OLTP tables can't change after they are created.
- Restarting the machines one by one stops requests for about a minute.
- A release may need a new, empty database. 0.4.0 did.

## 6. From files to a dashboard and a model

| I do | I see | If it fails, I'm told |
| --- | --- | --- |
| Point it at the files in my bucket | Their columns, types and number of rows | Which file and line is bad |
| Clean, join and total them into a new table | The table, whole, when the job ends | What went wrong. The old table is untouched |
| Run the job every night | New files once each, also if the job ran twice | Which files are missing |
| Open the dashboard with 32 people | Answers in under half a second | Why a question is slow |
| Train a model from the table | Each process gets its share, in the same order next time | Where it stopped, and it goes on from there |
| Open the same table in pandas or Spark | The same rows | Nothing. They are ordinary files |

Missing today
- I can't read files from a bucket or write a query's result to a table. Rows go through my program.
- No computed columns, no joins of three tables, no windows, no dates.
- Old files stay in the bucket forever.

## 7. A cache in front

| I do | I see | If it fails, I'm told |
| --- | --- | --- |
| Point my Redis client at it | It works, with my commands | Which command isn't supported |
| Set a memory limit and lifetimes | It never goes over, and keys end on time | That memory is full, if I chose not to evict |
| Add machines because we grew | Keys move while my app works | Which part hasn't moved |
| Nothing. A machine dies | Seconds later a replica answers. At most the last second is lost | Which keys have no copy left |

Missing today
- Retiring a primary that still runs can lose its last writes.
- Growth under real load hasn't been seen, only with a few keys.

## 8. Events from my app to my tables

| I do | I see | If it fails, I'm told |
| --- | --- | --- |
| Create a topic and publish | The number of each event | That it wasn't stored, or how to ask |
| Start three copies of my program | They share the events | Which one lost its turn |
| Send the topic to a table | One row for each event, seconds later | Which events don't fit, and why |
| Follow the changes of an OLTP table | Every committed change, in order | That it fell behind, and how far |
| Read last week's events again | From the moment I choose | Which is the oldest event left |

Missing today
- Changes of an OLTP table can't be followed.
- I can start at the oldest or the newest event, not at a moment.
- A clock that jumps forward deletes events early.
- A broker that returns with an empty disk is trusted as if it had kept its data.
