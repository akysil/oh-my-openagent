import assert from "node:assert/strict"
import { existsSync } from "node:fs"
import { appendFile, readdir, writeFile } from "node:fs/promises"
import { resolve, join } from "node:path"
const root = resolve("packages/memory-core/src")
const { identity, journal, daysAgo, ageTree, now, cleanupRoots } = await import(join(root,"retention/retention.test-support.ts"))
const { TranscriptJournal } = await import(join(root,"journal/store.ts"))
const { runRuntimeRetention, DEFAULT_RUNTIME_RETENTION } = await import(join(root,"retention/index.ts"))
try {
  const paths = await identity()
  const shapes = ["fully","never","partly"]
  for (const shape of shapes) {
    const dir = await journal(paths,shape,shape,daysAgo(30))
    const store = new TranscriptJournal({journalDir:dir})
    for (const suffix of ['{"kind":"user"', '{"kind":"assistant"']) {
      await appendFile(store.transcriptPath,suffix)
      await store.reconcile([{kind:"user",messageId:"u1",text:"first"}])
    }
    assert.equal((await readdir(dir)).filter(n=>n.startsWith("transcript.jsonl.torn-")).length,2)
    if (shape==="fully") await writeFile(join(dir,"transcript.jsonl.torn-notes"),"keep")
    await ageTree(dir,daysAgo(30))
  }
  const report = await runRuntimeRetention({paths,now,policy:{...DEFAULT_RUNTIME_RETENTION,discardUnreflectedJournals:true}})
  const files = {}
  for (const shape of shapes) {
    const dir = join(paths.transcripts,shape)
    files[shape] = existsSync(dir) ? (await readdir(dir)).sort() : null
  }
  console.log(report.journals, files)
  assert.deepEqual(files,{fully:["state.json","transcript.jsonl.torn-notes"],never:null,partly:["state.json"]})
  assert.deepEqual(report.journals.removed,shapes)
} finally {await cleanupRoots()}
