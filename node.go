package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

type LogEntry struct {
	Term    int
	Index   int
	Command map[string]string
}

type RequestVoteArgs struct {
	Term         int
	CandidateId  string
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         int
	LeaderId     string
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term          int
	Success       bool
	ConflictIndex int
}

type Raft struct {
	mu           sync.Mutex
	me           string
	peers        []string
	currentTerm  int
	votedFor     string
	log          []LogEntry
	commitIndex  int
	lastApplied  int
	nextIndex    map[string]int
	matchIndex   map[string]int
	state        string
	leaderId     string
	electionTime time.Time
	heartbeat    time.Duration
	kvStore      map[string]string
	persistFile  string
}

func (rf *Raft) persist() {
	data, err := json.Marshal(map[string]interface{}{
		"currentTerm": rf.currentTerm,
		"votedFor":    rf.votedFor,
		"log":         rf.log,
	})
	if err != nil {
		log.Printf("Persist error: %v", err)
		return
	}
	tmpFile := rf.persistFile + ".tmp"
	if err := os.WriteFile(tmpFile, data, 0644); err != nil {
		log.Printf("Persist write tmp error: %v", err)
		return
	}
	os.Rename(tmpFile, rf.persistFile)
}

func (rf *Raft) readPersist() {
	data, err := os.ReadFile(rf.persistFile)
	if err != nil {
		return
	}
	var saved map[string]interface{}
	json.Unmarshal(data, &saved)
	if term, ok := saved["currentTerm"].(float64); ok {
		rf.currentTerm = int(term)
	}
	if voted, ok := saved["votedFor"].(string); ok {
		rf.votedFor = voted
	}
	if logEntries, ok := saved["log"].([]interface{}); ok {
		rf.log = make([]LogEntry, len(logEntries))
		for i, entry := range logEntries {
			e, _ := entry.(map[string]interface{})
			term, _ := e["Term"].(float64)
			index, _ := e["Index"].(float64)
			cmd, _ := e["Command"].(map[string]interface{})
			command := make(map[string]string)
			for k, v := range cmd {
				if s, ok := v.(string); ok {
					command[k] = s
				}
			}
			rf.log[i] = LogEntry{
				Term:    int(term),
				Index:   int(index),
				Command: command,
			}
		}
	}
}

func (rf *Raft) lastLogIndex() int {
	if len(rf.log) == 0 {
		return 0
	}
	return rf.log[len(rf.log)-1].Index
}

func (rf *Raft) lastLogTerm() int {
	if len(rf.log) == 0 {
		return 0
	}
	return rf.log[len(rf.log)-1].Term
}

func (rf *Raft) resetElectionTimer() {
	rf.electionTime = time.Now().Add(time.Duration(150+rand.Intn(150)) * time.Millisecond)
}

func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.persist()

	reply.Term = rf.currentTerm
	reply.VoteGranted = false

	if args.Term < rf.currentTerm {
		return
	}

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = ""
		rf.state = "Follower"
		rf.persist()
	}

	if (rf.votedFor == "" || rf.votedFor == args.CandidateId) &&
		(args.LastLogTerm > rf.lastLogTerm() ||
			(args.LastLogTerm == rf.lastLogTerm() && args.LastLogIndex >= rf.lastLogIndex())) {
		rf.votedFor = args.CandidateId
		reply.VoteGranted = true
		rf.resetElectionTimer()
		rf.persist()
	}
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.persist()

	reply.Term = rf.currentTerm
	reply.Success = false
	reply.ConflictIndex = 1

	if args.Term < rf.currentTerm {
		return
	}

	rf.currentTerm = args.Term
	rf.state = "Follower"
	rf.leaderId = args.LeaderId
	rf.resetElectionTimer()

	if args.PrevLogIndex > 0 {
		if args.PrevLogIndex > rf.lastLogIndex() {
			reply.ConflictIndex = rf.lastLogIndex() + 1
			return
		}
		if rf.log[args.PrevLogIndex-1].Term != args.PrevLogTerm {
			for i := args.PrevLogIndex - 1; i >= 0 && rf.log[i].Term == rf.log[args.PrevLogIndex-1].Term; i-- {
				reply.ConflictIndex = i + 1
			}
			return
		}
	}

	reply.Success = true

	if len(args.Entries) > 0 {
		rf.log = rf.log[:args.PrevLogIndex]
		rf.log = append(rf.log, args.Entries...)
		rf.persist()
	}

	if args.LeaderCommit > rf.commitIndex {
		if args.LeaderCommit < rf.lastLogIndex() {
			rf.commitIndex = args.LeaderCommit
		} else {
			rf.commitIndex = rf.lastLogIndex()
		}
	}
}

func (rf *Raft) sendRequestVote(server string, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	url := fmt.Sprintf("http://%s/raft/requestVote", server)
	data, _ := json.Marshal(args)
	resp, err := http.Post(url, "application/json", strings.NewReader(string(data)))
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	json.NewDecoder(resp.Body).Decode(reply)
	return true
}

func (rf *Raft) sendAppendEntries(server string, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	url := fmt.Sprintf("http://%s/raft/appendEntries", server)
	data, _ := json.Marshal(args)
	resp, err := http.Post(url, "application/json", strings.NewReader(string(data)))
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	json.NewDecoder(resp.Body).Decode(reply)
	return true
}

func (rf *Raft) startElection() {
	rf.mu.Lock()
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.state = "Candidate"
	rf.resetElectionTimer()
	term := rf.currentTerm
	lastLogIndex := rf.lastLogIndex()
	lastLogTerm := rf.lastLogTerm()
	rf.persist()
	rf.mu.Unlock()

	votes := 1
	granted := 1

	for _, peer := range rf.peers {
		go func(peer string) {
			args := &RequestVoteArgs{
				Term:         term,
				CandidateId:  rf.me,
				LastLogIndex: lastLogIndex,
				LastLogTerm:  lastLogTerm,
			}
			reply := &RequestVoteReply{}
			if rf.sendRequestVote(peer, args, reply) {
				rf.mu.Lock()
				defer rf.mu.Unlock()
				votes++
				if reply.Term > rf.currentTerm {
					rf.currentTerm = reply.Term
					rf.state = "Follower"
					rf.votedFor = ""
					rf.persist()
					return
				}
				if reply.VoteGranted && rf.state == "Candidate" {
					granted++
					if granted > len(rf.peers)/2 {
						rf.state = "Leader"
						rf.leaderId = rf.me
						rf.nextIndex = make(map[string]int)
						rf.matchIndex = make(map[string]int)
						for _, p := range rf.peers {
							rf.nextIndex[p] = rf.lastLogIndex() + 1
							rf.matchIndex[p] = 0
						}
					}
				}
			}
		}(peer)
	}
}

func (rf *Raft) sendHeartbeats() {
	for _, peer := range rf.peers {
		go func(peer string) {
			rf.mu.Lock()
			if rf.state != "Leader" {
				rf.mu.Unlock()
				return
			}

			prevLogIndex := rf.nextIndex[peer] - 1
			prevLogTerm := 0
			if prevLogIndex > 0 {
				prevLogTerm = rf.log[prevLogIndex-1].Term
			}

			entries := []LogEntry{}
			if rf.nextIndex[peer] <= rf.lastLogIndex() {
				entries = rf.log[rf.nextIndex[peer]-1:]
			}

			args := &AppendEntriesArgs{
				Term:         rf.currentTerm,
				LeaderId:     rf.me,
				PrevLogIndex: prevLogIndex,
				PrevLogTerm:  prevLogTerm,
				Entries:      entries,
				LeaderCommit: rf.commitIndex,
			}
			rf.mu.Unlock()

			reply := &AppendEntriesReply{}
			if rf.sendAppendEntries(peer, args, reply) {
				rf.mu.Lock()
				defer rf.mu.Unlock()

				if reply.Term > rf.currentTerm {
					rf.currentTerm = reply.Term
					rf.state = "Follower"
					rf.votedFor = ""
					rf.persist()
					return
				}

				if rf.state != "Leader" || args.Term != rf.currentTerm {
					return
				}

				if reply.Success {
					rf.matchIndex[peer] = args.PrevLogIndex + len(args.Entries)
					rf.nextIndex[peer] = rf.matchIndex[peer] + 1

					for i := rf.lastLogIndex(); i > rf.commitIndex; i-- {
						if rf.log[i-1].Term == rf.currentTerm {
							count := 1
							for _, p := range rf.peers {
								if rf.matchIndex[p] >= i {
									count++
								}
							}
							if count > len(rf.peers)/2 {
								rf.commitIndex = i
								break
							}
						}
					}
				} else {
					rf.nextIndex[peer] = reply.ConflictIndex
				}
			}
		}(peer)
	}
}

func (rf *Raft) applyLog() {
	for rf.lastApplied < rf.commitIndex {
		rf.lastApplied++
		entry := rf.log[rf.lastApplied-1]
		op := entry.Command["op"]
		key := entry.Command["key"]
		value := entry.Command["value"]
		switch op {
		case "SET":
			rf.kvStore[key] = value
		case "DELETE":
			delete(rf.kvStore, key)
		}
	}
}

func (rf *Raft) ticker() {
	for {
		time.Sleep(10 * time.Millisecond)
		rf.mu.Lock()
		state := rf.state
		rf.mu.Unlock()

		if state == "Leader" {
			rf.sendHeartbeats()
			time.Sleep(rf.heartbeat)
		} else {
			rf.mu.Lock()
			if time.Now().After(rf.electionTime) {
				rf.mu.Unlock()
				rf.startElection()
			} else {
				rf.mu.Unlock()
			}
		}
		rf.mu.Lock()
		rf.applyLog()
		rf.mu.Unlock()
	}
}

func MakeRaft(me string, peers []string, persistFile string) *Raft {
	rf := &Raft{}
	rf.me = me
	rf.peers = peers
	rf.state = "Follower"
	rf.currentTerm = 0
	rf.votedFor = ""
	rf.log = []LogEntry{}
	rf.commitIndex = 0
	rf.lastApplied = 0
	rf.kvStore = make(map[string]string)
	rf.persistFile = persistFile
	rf.heartbeat = 50 * time.Millisecond
	rf.readPersist()
	rf.resetElectionTimer()
	return rf
}

func main() {
	id := flag.String("id", "", "Node ID")
	addr := flag.String("addr", "", "Node address")
	peers := flag.String("peers", "", "Comma-separated peer addresses")
	flag.Parse()

	peerList := strings.Split(*peers, ",")
	persistFile := fmt.Sprintf("raft_%s.json", *id)
	rand.Seed(time.Now().UnixNano())

	rf := MakeRaft(*addr, peerList, persistFile)

	go rf.ticker()

	http.HandleFunc("/raft/requestVote", func(w http.ResponseWriter, r *http.Request) {
		var args RequestVoteArgs
		json.NewDecoder(r.Body).Decode(&args)
		var reply RequestVoteReply
		rf.RequestVote(&args, &reply)
		json.NewEncoder(w).Encode(reply)
	})

	http.HandleFunc("/raft/appendEntries", func(w http.ResponseWriter, r *http.Request) {
		var args AppendEntriesArgs
		json.NewDecoder(r.Body).Decode(&args)
		var reply AppendEntriesReply
		rf.AppendEntries(&args, &reply)
		json.NewEncoder(w).Encode(reply)
	})

	http.HandleFunc("/kv/", func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/kv/")
		rf.mu.Lock()
		state := rf.state
		leader := rf.leaderId
		rf.mu.Unlock()

		if r.Method == "GET" {
			rf.mu.Lock()
			value := rf.kvStore[key]
			rf.mu.Unlock()
			json.NewEncoder(w).Encode(map[string]string{"key": key, "value": value})
			return
		}

		if state != "Leader" {
			http.Error(w, fmt.Sprintf("Not leader. Leader is %s", leader), http.StatusServiceUnavailable)
			return
		}

		var cmd map[string]string
		if r.Method == "PUT" || r.Method == "POST" {
			body, _ := io.ReadAll(r.Body)
			json.Unmarshal(body, &cmd)
			if cmd == nil {
				cmd = make(map[string]string)
			}
			cmd["op"] = "SET"
			cmd["key"] = key
		} else if r.Method == "DELETE" {
			cmd = map[string]string{"op": "DELETE", "key": key}
		}

		rf.mu.Lock()
		term := rf.currentTerm
		index := rf.lastLogIndex() + 1
		rf.log = append(rf.log, LogEntry{Term: term, Index: index, Command: cmd})
		rf.persist()
		rf.mu.Unlock()

		for {
			rf.mu.Lock()
			applied := rf.commitIndex >= index
			currentTerm := rf.currentTerm
			rf.mu.Unlock()
			if applied {
				json.NewEncoder(w).Encode(map[string]string{"status": "ok", "key": key})
				break
			}
			if currentTerm != term {
				http.Error(w, "Leader changed", http.StatusServiceUnavailable)
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
	})

	http.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		rf.mu.Lock()
		defer rf.mu.Unlock()
		json.NewEncoder(w).Encode(map[string]interface{}{
			"nodeId":   *id,
			"addr":     *addr,
			"role":     rf.state,
			"term":     rf.currentTerm,
			"leaderId": rf.leaderId,
			"logSize":  len(rf.log),
			"commit":   rf.commitIndex,
			"applied":  rf.lastApplied,
		})
	})

	log.Printf("Node %s starting on %s, peers: %v", *id, *addr, peerList)
	log.Fatal(http.ListenAndServe(*addr, nil))
}