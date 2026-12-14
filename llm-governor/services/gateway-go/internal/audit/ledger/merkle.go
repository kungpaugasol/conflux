package ledger

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
)

// LeafHash binds a tenant id to its anchored head hash.
func LeafHash(tenantID, headHash string) string {
	sum := sha256.Sum256([]byte(tenantID + "\n" + headHash))
	return hex.EncodeToString(sum[:])
}

// ProofStep is one sibling hash in a Merkle inclusion proof. Right is true
// when the sibling is on the right of the current node.
type ProofStep struct {
	Hash  string `json:"hash"`
	Right bool   `json:"right"`
}

// MerkleProof proves that LeafHash is included in the Merkle root.
type MerkleProof struct {
	LeafHash string      `json:"leaf_hash"`
	Steps    []ProofStep `json:"steps"`
}

func hashPair(left, right string) string {
	sum := sha256.Sum256([]byte(left + right))
	return hex.EncodeToString(sum[:])
}

// BuildMerkleRoot computes the root over leaf hashes. Odd nodes are promoted
// unchanged to the next level.
func BuildMerkleRoot(leaves []string) (string, error) {
	if len(leaves) == 0 {
		return "", errors.New("ledger: merkle tree requires at least one leaf")
	}
	level := append([]string(nil), leaves...)
	for len(level) > 1 {
		next := make([]string, 0, (len(level)+1)/2)
		for i := 0; i < len(level); i += 2 {
			if i+1 < len(level) {
				next = append(next, hashPair(level[i], level[i+1]))
			} else {
				next = append(next, level[i])
			}
		}
		level = next
	}
	return level[0], nil
}

// BuildMerkleProof builds an inclusion proof for leaves[index].
func BuildMerkleProof(leaves []string, index int) (MerkleProof, error) {
	if len(leaves) == 0 {
		return MerkleProof{}, errors.New("ledger: merkle tree requires at least one leaf")
	}
	if index < 0 || index >= len(leaves) {
		return MerkleProof{}, fmt.Errorf("ledger: leaf index %d out of range", index)
	}
	proof := MerkleProof{LeafHash: leaves[index]}
	level := append([]string(nil), leaves...)
	idx := index
	for len(level) > 1 {
		next := make([]string, 0, (len(level)+1)/2)
		for i := 0; i < len(level); i += 2 {
			if i+1 < len(level) {
				next = append(next, hashPair(level[i], level[i+1]))
			} else {
				next = append(next, level[i])
			}
		}
		if idx%2 == 0 {
			if idx+1 < len(level) {
				proof.Steps = append(proof.Steps, ProofStep{Hash: level[idx+1], Right: true})
			}
		} else {
			proof.Steps = append(proof.Steps, ProofStep{Hash: level[idx-1], Right: false})
		}
		level = next
		idx /= 2
	}
	return proof, nil
}

// VerifyMerkleProof checks a leaf proof against root.
func VerifyMerkleProof(root string, proof MerkleProof) error {
	if proof.LeafHash == "" {
		return errors.New("ledger: merkle proof missing leaf hash")
	}
	cur := proof.LeafHash
	for _, step := range proof.Steps {
		if step.Right {
			cur = hashPair(cur, step.Hash)
		} else {
			cur = hashPair(step.Hash, cur)
		}
	}
	if cur != root {
		return fmt.Errorf("ledger: merkle proof root mismatch")
	}
	return nil
}
