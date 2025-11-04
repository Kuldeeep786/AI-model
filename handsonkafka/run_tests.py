#!/usr/bin/env python3
import unittest
import sys
import os

# Add the parent directory to the Python path
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

def run_tests():
    """
    Run all tests in the tests directory.
    """
    # Discover and run tests
    test_loader = unittest.TestLoader()
    test_suite = test_loader.discover('tests')
    
    # Run the tests
    test_runner = unittest.TextTestRunner(verbosity=2)
    result = test_runner.run(test_suite)
    
    # Return the number of failures and errors
    return len(result.failures) + len(result.errors)

if __name__ == "__main__":
    print("Running Kafka User Events tests...")
    
    # Run the tests
    exit_code = run_tests()
    
    # Exit with the number of failures and errors
    sys.exit(exit_code)