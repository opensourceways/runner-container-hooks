import { execFileSync, spawnSync } from 'child_process'
import * as fs from 'fs'
import * as os from 'os'
import * as path from 'path'
import * as tar from 'tar-fs'
import { podExtractScript } from '../src/k8s'
import { listDirAllCommand, listFilesStatCommand } from '../src/k8s/utils'

function commandPath(name: string): string {
  return execFileSync('sh', ['-c', `command -v ${name}`], {
    encoding: 'utf8'
  }).trim()
}

// Builds a PATH directory that resolves only the given external commands so
// the generated shell snippets can be exercised without `find`. Commands that
// the shell implements as builtins (cd, [, command, ...) need no symlink.
function binDirWithoutFind(commands: string[]): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'hooks-bin-'))
  for (const command of commands) {
    fs.symlinkSync(commandPath(command), path.join(dir, command))
  }
  return dir
}

function runListing(
  cmd: string,
  env?: NodeJS.ProcessEnv,
  shell = '/bin/sh'
): string[] {
  const output = execFileSync(shell, ['-c', cmd], {
    encoding: 'utf8',
    env
  })
  return output
    .split('\n')
    .filter(line => line.length > 0)
    .sort()
}

async function packToBuffer(dir: string): Promise<Buffer> {
  return new Promise<Buffer>((resolve, reject) => {
    const chunks: Buffer[] = []
    const pack = tar.pack(dir)
    pack.on('data', (chunk: Buffer) => chunks.push(chunk))
    pack.on('end', () => resolve(Buffer.concat(chunks)))
    pack.on('error', reject)
  })
}

describe('listing commands without find', () => {
  let fixtureDir: string
  let emptyBin: string

  beforeEach(() => {
    fixtureDir = fs.mkdtempSync(path.join(os.tmpdir(), 'hooks-listing-'))
    fs.mkdirSync(path.join(fixtureDir, 'nested', 'deep'), {
      recursive: true
    })
    fs.mkdirSync(path.join(fixtureDir, '_runner_hook_responses'))
    fs.mkdirSync(path.join(fixtureDir, '.hiddenDir'))
    fs.writeFileSync(path.join(fixtureDir, 'root.txt'), 'root')
    fs.writeFileSync(path.join(fixtureDir, '.hidden'), 'hidden')
    fs.writeFileSync(
      path.join(fixtureDir, 'nested', 'deep', 'inner file.txt'),
      'inner'
    )
    fs.writeFileSync(path.join(fixtureDir, '.hiddenDir', 'secret'), 'secret')
    fs.writeFileSync(
      path.join(fixtureDir, '_runner_hook_responses', 'ignored.txt'),
      'ignored'
    )
    fs.symlinkSync(
      path.join(fixtureDir, 'root.txt'),
      path.join(fixtureDir, 'link.txt')
    )
    emptyBin = binDirWithoutFind(['stat'])
  })

  afterEach(() => {
    fs.rmSync(fixtureDir, { recursive: true, force: true })
    fs.rmSync(emptyBin, { recursive: true, force: true })
  })

  it('lists the same files via find and via the POSIX shell fallback', () => {
    const shells = fs.existsSync('/bin/bash')
      ? ['/bin/sh', '/bin/bash']
      : ['/bin/sh']
    for (const shell of shells) {
      for (const format of ['%s %n', '%Y %s %n']) {
        const cmd = listFilesStatCommand(fixtureDir, format)
        const withFind = runListing(cmd, undefined, shell)
        const withoutFind = runListing(
          cmd,
          { ...process.env, PATH: emptyBin },
          shell
        )

        expect(withFind.length).toBeGreaterThan(0)
        expect(withoutFind).toEqual(withFind)
        expect(withFind.some(line => line.endsWith('./.hidden'))).toBe(true)
        expect(
          withFind.some(line => line.endsWith('./nested/deep/inner file.txt'))
        ).toBe(true)
        expect(
          withFind.some(line => line.includes('_runner_hook_responses'))
        ).toBe(false)
        expect(withFind.some(line => line.endsWith('./link.txt'))).toBe(false)
      }
    }
  })

  it('listDirAllCommand keeps stat -c %s %n and shell-quotes spaces', () => {
    const cmd = listDirAllCommand('/path with spaces')
    expect(cmd).toContain("cd '/path with spaces' || exit 1")
    expect(cmd).toContain("stat -c '%s %n'")
    expect(cmd).toContain('command -v find')
    expect(cmd).toContain('list_files_stat')
  })
})

describe('podExtractScript without find', () => {
  it('falls back to chmod -R when find is unavailable', () => {
    const script = podExtractScript('/__w', '')
    expect(script).toContain('command -v find')
    expect(script).toContain('chmod -R u+rwX /__w 2>/dev/null')
  })

  it('applies the permission fixup without find', async () => {
    const sourceDir = fs.mkdtempSync(path.join(os.tmpdir(), 'hooks-src-'))
    const destDir = fs.mkdtempSync(path.join(os.tmpdir(), 'hooks-dst-'))
    const binDir = binDirWithoutFind([
      'tar',
      'chmod',
      'grep',
      'cat',
      'rm',
      'sync'
    ])
    try {
      const sourceFile = path.join(sourceDir, 'file.txt')
      fs.writeFileSync(sourceFile, 'content')
      fs.chmodSync(sourceFile, 0o000)
      const archive = await packToBuffer(sourceDir)

      const script = podExtractScript(destDir, '')
      const result = spawnSync('/bin/sh', ['-c', script], {
        input: archive,
        env: { ...process.env, PATH: binDir }
      })

      expect(result.status).toBe(0)
      const extracted = path.join(destDir, 'file.txt')
      expect(fs.readFileSync(extracted, 'utf8')).toBe('content')
      const mode = fs.statSync(extracted).mode & 0o777
      expect(mode & 0o600).toBe(0o600)
    } finally {
      fs.rmSync(sourceDir, { recursive: true, force: true })
      fs.rmSync(destDir, { recursive: true, force: true })
      fs.rmSync(binDir, { recursive: true, force: true })
    }
  })
})
