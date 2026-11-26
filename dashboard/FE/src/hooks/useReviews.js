import { useCallback, useEffect, useState } from 'react';

const REVIEWS_KEY = 'fraud-dashboard-reviews';

function loadReviews() {
  try {
    return JSON.parse(localStorage.getItem(REVIEWS_KEY)) || {};
  } catch {
    return {};
  }
}

// Analyst review actions per tx_id, kept in the browser only.
export function useReviews() {
  const [reviews, setReviews] = useState(loadReviews);

  useEffect(() => {
    try {
      localStorage.setItem(REVIEWS_KEY, JSON.stringify(reviews));
    } catch {
      // storage unavailable (private mode): reviews live for this session only
    }
  }, [reviews]);

  const review = useCallback((txId, action) => {
    setReviews((prev) => ({ ...prev, [txId]: { action, at: new Date().toISOString() } }));
  }, []);

  return [reviews, review];
}
