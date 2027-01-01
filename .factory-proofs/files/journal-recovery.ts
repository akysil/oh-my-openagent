import assert from "node:assert/strict"
import { mkdtemp, readFile, writeFile, rm, readdir } from "node:fs/promises"
import { tmpdir } from "node:os"
import { join, resolve } from "node:path"
const { TranscriptJournal } = await import(resolve("packages/memory-core/src/journal/store.ts"))
const mode = process.argv[2]
const journalDir = await mkdtemp(join(tmpdir(), "journal-"))
try {
  const store = new TranscriptJournal({ journalDir })
  const path = store.transcriptPath
  const turns = ["first é", "next 水", "third"].map((text,i)=>({kind:"user",messageId:String(i),text}))
  await store.reconcile(turns.slice(0,1))
  const prefix = await readFile(path)
  const writer = new TranscriptJournal({journalDir})
  await writer.reconcile(turns.slice(0,2))
  const full = await readFile(path)
  const line = full.subarray(prefix.length)
  if (mode === "strict") {
    for (const bad of ["{\n", "{\n"+line, "{}"]) {
      await writeFile(path, prefix+bad)
      store.releaseCache()
      await assert.rejects(store.reconcile(turns), /JSON|Invalid transcript/)
    }
    console.log("strict validation preserved")
  } else {
    if (mode === "first") await writeFile(path,line.subarray(0,line.indexOf("水")+1))
    else if (mode !== "healthy") await writeFile(path,full.subarray(0,mode.endsWith("lf")?-1:-9))
    if (!mode.startsWith("growth")) store.releaseCache()
    const existing = mode==="first"?0:mode.endsWith("lf")||mode==="healthy"?2:1
    const damaged = await readFile(path)
    if (!mode.startsWith("growth")) {
      assert.deepEqual((await store.readEntries()).map(row=>row.text),turns.slice(0,existing).map(row=>row.text))
      assert.deepEqual(await readFile(path),damaged)
    }
    assert.deepEqual(await store.reconcile(turns),{appended:3-existing,skipped:existing})
    if (existing<2) {
      const backups = (await readdir(journalDir)).filter(name=>name.startsWith("transcript.jsonl.torn-"))
      assert.equal(backups.length,1)
      assert.deepEqual(await readFile(join(journalDir,backups[0])),damaged.subarray(damaged.lastIndexOf(10)+1))
    }
    if (existing) assert.deepEqual((await readFile(path)).subarray(0,prefix.length),prefix)
    store.releaseCache()
    const locked = await store.readEntries()
    assert.deepEqual(locked.map(row=>row.text), turns.map(row=>row.text))
    assert.deepEqual(await store.readEntriesSnapshot(),locked)
    assert.deepEqual(await store.reconcile(turns),{appended:0,skipped:3})
    console.log(mode,locked.map(row=>row.text),"cold locked and snapshot reads agree, replay skipped 3")
  }
} finally { await rm(journalDir,{recursive:true,force:true}) }
