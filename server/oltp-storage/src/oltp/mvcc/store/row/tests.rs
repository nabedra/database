use super::*;

#[tokio::test]
async fn vs16_collection_deletes_fit_the_budget_and_forget_a_row_atomically() {
    let fixture = super::super::tests::Fixture::open(Some(&nabedra_kv::fs::FaultFs::new())).await;
    fixture
        .machine
        .store()
        .read(APPLY, |view| {
            let mut page = CollectionPage::new();
            assert!(!page.has_deletes());

            let cost = view.delete_cost(1);
            page.bytes = COLLECT_BYTES - cost;
            assert!(page.delete(view, vec![1]));
            assert!(page.has_deletes());
            assert_eq!(page.bytes, COLLECT_BYTES);
            assert!(!page.delete(view, vec![2]));

            let pair_cost = view.delete_cost(1) + view.delete_cost(2);
            let mut page = CollectionPage::new();
            page.bytes = COLLECT_BYTES - pair_cost + 1;
            assert!(!page.forget_row(view, &[1], &[2, 3]));
            assert!(!page.has_deletes());
            assert_eq!(page.removed_heads, 0);
            page.bytes -= 1;
            assert!(page.forget_row(view, &[1], &[2, 3]));
            assert_eq!(page.bytes, COLLECT_BYTES);
            assert_eq!(page.deletes, [vec![1], vec![2, 3]]);
            assert_eq!((page.removed_heads, page.versions), (1, 1));

            let mut page = CollectionPage::new();
            let head = vec![0; COLLECT_BYTES];
            assert!(page.forget_row(view, &head, &[2, 3]));
            assert_eq!(page.bytes, view.delete_cost(head.len()) + view.delete_cost(2));
            assert_eq!(page.removed_heads, 1);
            view.copy_output(b"")
        })
        .await
        .unwrap();
}
