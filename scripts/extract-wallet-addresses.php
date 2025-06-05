<?php
/**
 * Extract wallet addresses from Laravel database
 * Usage: php extract-wallet-addresses.php > wallet_addresses.txt
 */

// Database connection settings - adjust as needed
$host = 'localhost';
$dbname = 'poet_crypto';
$username = 'root';
$password = '';

try {
    $pdo = new PDO("mysql:host=$host;dbname=$dbname;charset=utf8", $username, $password);
    $pdo->setAttribute(PDO::ATTR_ERRMODE, PDO::ERRMODE_EXCEPTION);
    
    // Get all unique wallet addresses that are valid Ethereum addresses
    $sql = "SELECT DISTINCT wallet_address, status, amount_received 
            FROM payments 
            WHERE wallet_address REGEXP '^0x[a-fA-F0-9]{40}$'
            ORDER BY created_at";
    
    $stmt = $pdo->prepare($sql);
    $stmt->execute();
    
    $results = $stmt->fetchAll(PDO::FETCH_ASSOC);
    
    foreach ($results as $row) {
        // Output just the address for the audit tool
        echo $row['wallet_address'] . "\n";
        
        // Optional: Add status as comment for manual review
        // echo "# Status: " . $row['status'] . ", USDC received: " . $row['amount_received'] . "\n";
    }
    
    // Output summary to stderr
    fprintf(STDERR, "Extracted %d unique wallet addresses\n", count($results));
    
} catch (PDOException $e) {
    fprintf(STDERR, "Database error: " . $e->getMessage() . "\n");
    exit(1);
}
?>