# Screenshots

The dashboard of z-strawberries, page by page. The overview is at the top of the
[README](../README.md).

<table>
  <tr>
    <td width="50%"><img src="screenshots/job-running.png" alt="A running job"><br>
      <sub><b>A running job:</b> live progress, every SQL insert with its undo pending, Stop or Interrupt.</sub></td>
    <td width="50%"><img src="screenshots/job-stopped-reverted.png" alt="A stopped job"><br>
      <sub><b>After Stop:</b> what happened in one sentence, every side effect undone, newest first.</sub></td>
  </tr>
  <tr>
    <td width="50%"><img src="screenshots/jobs.png" alt="Jobs"><br>
      <sub><b>Jobs:</b> search, filter by queue and status, errors in the list, updated live.</sub></td>
    <td width="50%"><img src="screenshots/jobs-failed.png" alt="Failed jobs"><br>
      <sub><b>Failed jobs:</b> one click from the overview; the filter is in the address, so it can be shared, and all of them run again after a count.</sub></td>
  </tr>
  <tr>
    <td width="50%"><img src="screenshots/flow.png" alt="Flow"><br>
      <sub><b>Flows:</b> a parent job, its children, and why it failed.</sub></td>
    <td width="50%"><img src="screenshots/scheduled.png" alt="Scheduled"><br>
      <sub><b>Scheduled:</b> delayed, recurring and cron jobs in any time zone; reschedule or run now.</sub></td>
  </tr>
  <tr>
    <td width="50%"><img src="screenshots/enqueue.png" alt="New job"><br>
      <sub><b>New job:</b> pick queue and handler, fill the payload as fields, run now, later, repeated or on cron.</sub></td>
    <td width="50%"><img src="screenshots/topics.png" alt="Topics"><br>
      <sub><b>Hub topics:</b> add, change and remove subscribers, publish an event, see the jobs it created.</sub></td>
  </tr>
  <tr>
    <td width="50%"><img src="screenshots/batches.png" alt="Batches"><br>
      <sub><b>Batches:</b> every import and bulk enqueue, newest first, with how far it is and how many did not succeed.</sub></td>
    <td width="50%"><img src="screenshots/batch.png" alt="One batch"><br>
      <sub><b>One batch:</b> its jobs by status, the callback job enqueued once when every job has ended, and its unsuccessful jobs run again in one click.</sub></td>
  </tr>
  <tr>
    <td width="50%"><img src="screenshots/usage.png" alt="Usage"><br>
      <sub><b>Usage:</b> the jobs that used the most CPU and the most memory; running jobs show what they used so far.</sub></td>
    <td width="50%"></td>
  </tr>
  <tr>
    <td width="50%"><img src="screenshots/job-retry.png" alt="Retry rules and saved progress"><br>
      <sub><b>Retry rules and saved progress:</b> user_not_found ran create_customer and tried again; network_error was retried and resumed at the receipt step, so the card was charged once.</sub></td>
    <td width="50%"><img src="screenshots/projects.png" alt="Organization and projects"><br>
      <sub><b>Organization and projects:</b> the organization set at build or start, every project with its jobs and queues. Open a project (the picker in the sidebar switches the whole dashboard), change its queues, remove it, or create a new one with its queues.</sub></td>
  </tr>
  <tr>
    <td width="50%"><img src="screenshots/workers.png" alt="Script workers"><br>
      <sub><b>Script workers:</b> write a job handler in JavaScript, Python or Ruby, start from a template, test it with a payload and see its output, set its time and memory limits, then save it: jobs use it by name at once.</sub></td>
    <td width="50%"><img src="screenshots/import.png" alt="Import jobs from a file"><br>
      <sub><b>Import from a file:</b> drop a CSV or JSON file, read what is in it (columns, empty cells, repeated rows, bad email addresses), then enqueue one job per row now, at a time, or spread over a period.</sub></td>
  </tr>
  <tr>
    <td width="50%"><img src="screenshots/migrate.png" alt="Copy jobs"><br>
      <sub><b>Copy jobs from another system:</b> read a Sidekiq, Bull, Resque or custom Redis layout, see what each source holds, map queues and handlers, and copy with a live dry run.</sub></td>
    <td width="50%"><img src="screenshots/backup.png" alt="Backup"><br>
      <sub><b>Backup and restore:</b> pick everything or one queue and download; drop a backup file to see its jobs by status and history, compare each queue with the server now, read what the restore will do, then restore all of it or one queue.</sub></td>
  </tr>
  <tr>
    <td width="50%"><img src="screenshots/console.png" alt="Console"><br>
      <sub><b>Console:</b> the command line tool in the browser; click a job id to open it, watch live events, Ctrl+C to stop.</sub></td>
    <td width="50%"><img src="screenshots/api-docs.png" alt="API reference"><br>
      <sub><b>API reference at /docs:</b> every call with its parameters, body fields and responses, samples in curl, JavaScript and Python, and a form to try it on the server (with an API key and a project). No outside scripts.</sub></td>
  </tr>
</table>
