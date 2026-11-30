import Combine
import Foundation
import SQLite3

/// Notices when Antigravity is working.
///
/// Its transcripts are appended to as an agent runs, so a file written moments
/// ago is a turn in progress. The step *statuses* cannot be used for this —
/// every one of them says `DONE`, because a step is only written once it is
/// finished. Recency is the signal there is.
///
/// Without this the Gemini ring never showed the working state that Claude,
/// Cursor and Codex all had, and the store never learned Antigravity was busy,
/// so it stayed on its slow idle poll while usage was actively being spent.
final class AntigravityActivityMonitor: AgentActivityMonitor {
    @Published private(set) var sessions: [AgentSession] = []
    var sessionsPublisher: AnyPublisher<[AgentSession], Never> { $sessions.eraseToAnyPublisher() }

    private let roots: [URL]
    private let interval: TimeInterval
    /// How recently a transcript must have been written to count as live.
    /// Generous, because a model can think for a while between two lines.
    private let staleAfter: TimeInterval
    /// How long the exact same waiting step must persist before promoting a
    /// live turn from `.busy` to `.waiting`. Prevents transient permission
    /// checks in Turbo/auto-accept mode from flashing Waiting and ringing.
    private let waitingConfirmationDelay: TimeInterval
    private var timer: Timer?
    private var hasPolledOnce = false
    private var pendingWaiting: [String: (token: String, firstSeen: Date)] = [:]
    private var confirmedWaiting: [String: String] = [:]

    init(roots: [URL] = AntigravityActivity.transcriptRoots,
         interval: TimeInterval = 2,
         staleAfter: TimeInterval = 45,
         waitingConfirmationDelay: TimeInterval = 1.5) {
        self.roots = roots
        self.interval = interval
        self.staleAfter = staleAfter
        self.waitingConfirmationDelay = waitingConfirmationDelay
    }

    convenience init(profile: AntigravityProfile,
                     interval: TimeInterval = 2,
                     staleAfter: TimeInterval = 45,
                     waitingConfirmationDelay: TimeInterval = 1.5) {
        let roots = profile.slug == nil ? AntigravityActivity.transcriptRoots : [profile.brainDirectory]
        self.init(roots: roots, interval: interval, staleAfter: staleAfter,
                  waitingConfirmationDelay: waitingConfirmationDelay)
    }

    func start() {
        stop()
        poll()
        let timer = Timer(timeInterval: interval, repeats: true) { [weak self] _ in
            self?.poll()
        }
        RunLoop.main.add(timer, forMode: .common)
        self.timer = timer
    }

    func stop() {
        timer?.invalidate()
        timer = nil
        hasPolledOnce = false
        pendingWaiting.removeAll()
        confirmedWaiting.removeAll()
    }

    func poll(now: Date = Date()) {
        let observations = Self.readObservations(roots: roots, staleAfter: staleAfter, now: now)
        let found = stabilize(observations, now: now)
        guard found != sessions else { return }
        sessions = found
    }

    private func stabilize(_ observations: [Observation], now: Date) -> [AgentSession] {
        let liveIDs = Set(observations.map(\.session.id))
        pendingWaiting = pendingWaiting.filter { liveIDs.contains($0.key) }
        confirmedWaiting = confirmedWaiting.filter { liveIDs.contains($0.key) }

        var result: [AgentSession] = []
        for obs in observations {
            let session = obs.session
            guard session.state == .waiting else {
                pendingWaiting.removeValue(forKey: session.id)
                confirmedWaiting.removeValue(forKey: session.id)
                result.append(session)
                continue
            }

            let token = obs.waitingToken ?? "\(session.since.timeIntervalSince1970):\(session.waitingFor ?? "")"

            // If Codenotch opens onto an already-stalled waiting prompt (5s+ old),
            // seed it immediately as `.waiting` so SessionCompletionWatcher won't
            // mistake confirmation on the next tick for a fresh transition.
            let staleWaitingOnLaunch = !hasPolledOnce && now.timeIntervalSince(session.since) >= 5.0
            if waitingConfirmationDelay <= 0 || staleWaitingOnLaunch || confirmedWaiting[session.id] == token {
                pendingWaiting.removeValue(forKey: session.id)
                confirmedWaiting[session.id] = token
                result.append(session)
                continue
            }

            if let pending = pendingWaiting[session.id], pending.token == token {
                if now.timeIntervalSince(pending.firstSeen) >= waitingConfirmationDelay {
                    pendingWaiting.removeValue(forKey: session.id)
                    confirmedWaiting[session.id] = token
                    result.append(session)
                    continue
                }
            } else {
                pendingWaiting[session.id] = (token: token, firstSeen: now)
            }

            // Hold as `.busy` until the waiting step persists past the confirmation window.
            confirmedWaiting.removeValue(forKey: session.id)
            result.append(AgentSession(
                id: session.id,
                name: session.name,
                detail: L10n.t("Working"),
                state: .busy,
                waitingFor: nil,
                since: session.since,
                processID: session.processID
            ))
        }

        hasPolledOnce = true
        return result
    }

    private struct Observation {
        let session: AgentSession
        /// Identifies the specific waiting step/moment so consecutive auto-accepted
        /// steps never accumulate across polls as one long wait.
        let waitingToken: String?
    }

    /// Antigravity protobuf `CortexStepStatus` values in `conversations/<id>.db`:
    /// `2` = RUNNING, `3` = DONE, `9` = WAITING (for user input/permission).
    private static let waitingStepStatus = "9"
    /// `USER_INPUT` step boundary in `steps.step_type`.
    private static let userInputStepType = "14"

    /// The most recent turn across every install — the same reasoning as
    /// `AntigravityActivity.transcriptRoots`. Watching one directory meant the
    /// ring never span for anyone whose Antigravity wrote to another.
    static func read(roots: [URL], staleAfter: TimeInterval, now: Date = Date()) -> [AgentSession] {
        readObservations(roots: roots, staleAfter: staleAfter, now: now).map(\.session)
    }

    private static func readObservations(roots: [URL], staleAfter: TimeInterval, now: Date) -> [Observation] {
        roots
            .flatMap { readObservations(root: $0, staleAfter: staleAfter, now: now) }
            .max { $0.session.since < $1.session.since }
            .map { [$0] } ?? []
    }

    static func read(root: URL, staleAfter: TimeInterval, now: Date = Date()) -> [AgentSession] {
        readObservations(root: root, staleAfter: staleAfter, now: now).map(\.session)
    }

    private static func readObservations(root: URL, staleAfter: TimeInterval, now: Date) -> [Observation] {
        let manager = FileManager.default
        guard let trajectories = try? manager.contentsOfDirectory(
            at: root, includingPropertiesForKeys: nil
        ) else { return [] }

        var newest: (url: URL, modified: Date)?
        for trajectory in trajectories {
            // String path, not `appendingPathComponent`: that constructor
            // touches the filesystem per call, which is one syscall too many
            // in a loop over every conversation ever written, on every tick.
            // The same goes for `attributesOfItem`, which pulls every
            // extended attribute along with the date — `stat` is the one
            // syscall that answers this.
            let transcriptPath = trajectory.path
                + "/.system_generated/logs/transcript.jsonl"
            var info = stat()
            guard stat(transcriptPath, &info) == 0 else { continue }
            let modified = Date(timeIntervalSince1970:
                TimeInterval(info.st_mtimespec.tv_sec)
                + TimeInterval(info.st_mtimespec.tv_nsec) / 1_000_000_000)
            if newest == nil || modified > newest!.modified {
                newest = (URL(fileURLWithPath: transcriptPath), modified)
            }
        }

        guard let newest, let observation = observation(trajectory: newest.url,
                                                        modified: newest.modified,
                                                        staleAfter: staleAfter, now: now)
        else { return [] }
        return [observation]
    }

    static func tail(of url: URL, bytes: Int = 64 * 1024) -> Data? {
        guard let handle = try? FileHandle(forReadingFrom: url) else { return nil }
        defer { try? handle.close() }
        guard let end = try? handle.seekToEnd() else { return nil }
        let start = end > UInt64(bytes) ? end - UInt64(bytes) : 0
        guard (try? handle.seek(toOffset: start)) != nil else { return nil }
        return try? handle.readToEnd()
    }

    static func parseState(inTail data: Data) -> (state: AgentSession.State, waitingFor: String?) {
        let lines = data.split(separator: UInt8(ascii: "\n"), omittingEmptySubsequences: true)
        
        var isTurnOver = false
        
        for line in lines.reversed() {
            guard let json = (try? JSONSerialization.jsonObject(with: Data(line))) as? [String: Any],
                  let type = json["type"] as? String else { continue }
            
            if type == "USER_INPUT" {
                if isTurnOver {
                    return (.idle, nil)
                } else {
                    return (.busy, nil)
                }
            } else if type == "PLANNER_RESPONSE" {
                if let toolCalls = json["tool_calls"] as? [[String: Any]], !toolCalls.isEmpty {
                    for call in toolCalls {
                        guard let name = call["name"] as? String else { continue }
                        if name.contains("ask_question") {
                            return (.waiting, L10n.t("Question"))
                        }
                        if name.contains("multi_replace_file_content") || name.contains("write_to_file") || name.contains("replace_file_content") {
                            if let args = call["arguments"] as? [String: Any],
                               let meta = args["ArtifactMetadata"] as? [String: Any],
                               meta["RequestFeedback"] as? Bool == true {
                                return (.waiting, L10n.t("Approval"))
                            }
                        }
                    }
                    if !isTurnOver {
                        return (.busy, nil)
                    }
                } else {
                    isTurnOver = true
                }
            } else if type == "EPHEMERAL_MESSAGE" || type == "CONVERSATION_HISTORY" || type == "KNOWLEDGE_ARTIFACTS" || type == "CHECKPOINT" {
                continue
            } else {
                if !isTurnOver {
                    return (.busy, nil) // A tool response
                }
            }
        }
        
        return (.idle, nil)
    }

    static func session(
        trajectory: URL, modified: Date, staleAfter: TimeInterval, now: Date
    ) -> AgentSession? {
        observation(trajectory: trajectory, modified: modified, staleAfter: staleAfter, now: now)?.session
    }

    /// Only a transcript written within the window counts. An older one is a
    /// finished turn, and showing it as work in progress would be a guess
    /// dressed as a fact.
    private static func observation(
        trajectory: URL, modified: Date, staleAfter: TimeInterval, now: Date
    ) -> Observation? {
        var (state, waitingFor) = tail(of: trajectory).map(parseState(inTail:)) ?? (.idle, nil)
        var waitingToken: String?

        if state == .busy, let waitingIdx = waitingStepIndex(for: trajectory) {
            state = .waiting
            waitingFor = L10n.t("Permission")
            waitingToken = "sql:\(waitingIdx)"
        }

        let age = now.timeIntervalSince(modified)

        if state == .idle {
            if age <= 9 {
                state = .success
            } else {
                return nil
            }
        } else if state == .busy {
            // Fallback timeout for busy state, just in case the file stops updating
            // due to a crash but the state didn't become idle.
            guard age <= staleAfter + 15 else { return nil }
        }
        // If state == .waiting, we do not expire it, it remains indefinitely.

        // The trajectory's own directory names it; the file is always
        // `transcript.jsonl`.
        let id = trajectory.deletingLastPathComponent()
            .deletingLastPathComponent().deletingLastPathComponent().lastPathComponent

        let detail: String
        switch state {
        case .busy: detail = L10n.t("Working")
        case .waiting: detail = waitingFor ?? L10n.t("Waiting")
        case .success: detail = L10n.t("Complete")
        case .idle: detail = L10n.t("Idle")
        }

        let session = AgentSession(
            id: "antigravity.\(id)",
            name: "Antigravity",
            detail: detail,
            state: state,
            waitingFor: waitingFor,
            since: modified
        )
        return Observation(session: session, waitingToken: waitingToken)
    }

    private static func waitingStepIndex(for trajectory: URL) -> String? {
        let conversationURL = trajectory
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        let conversationID = conversationURL.lastPathComponent
        let dbURL = conversationURL
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .appendingPathComponent("conversations/\(conversationID).db")

        guard let db = SQLiteStore.open(dbURL) else { return nil }
        defer { sqlite3_close(db) }

        let rows = SQLiteStore.rows(
            in: db,
            sql: "SELECT idx, step_type, status FROM steps ORDER BY idx DESC LIMIT 16",
            columns: 3
        )
        for row in rows where row.count == 3 {
            let idx = row[0]
            let stepType = row[1]
            let status = row[2]
            if stepType == userInputStepType { break }
            if status == waitingStepStatus { return idx }
        }
        return nil
    }
}
